/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* The shared REPLY phase: a second thread (slot 0 here) takes runs of replies from the batch of thread 1 while the
 * owner delivers the rest. Every reply goes out once, in order per client, and a client that has entries in more than
 * one run is never taken by the second thread. Driven inline: the "threads" take turns, which covers the claiming
 * rules; the barrier and the memory ordering are the phase barrier's. */

#include "generated_wrappers.hpp"
#include "test_server_init.hpp"

#include <cstring>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

extern "C" {
#include "connection.h"
#include "fastpath.h"
#include "io_threads.h"
#include "module.h"
#include "poller.h"
#include "server.h"
#include "staged_loop.h"
extern hashtableType commandSetType;
extern dictType keylistDictType;
void createSharedObjects(void);
}

static const char *sr_logfile = "/dev/null";

class FastpathSharedReplyTest : public ::testing::Test {
  protected:
    static void SetUpTestSuite() {
        monotonicInit();
        memset(&server, 0, sizeof(server));
        server.hz = CONFIG_DEFAULT_HZ;
        server.logfile = const_cast<char *>(sr_logfile);
        server.verbosity = LL_WARNING;
        server.main_thread_id = pthread_self();
        server.client_max_querybuf_len = 1024ll * 1024 * 1024;
        server.proto_max_bulk_len = 512ll * 1024 * 1024;
        server.maxclients = 1000;
        server.el = aeCreateEventLoop(1024);
        createSharedObjects();
        unitTestInitModulesSystem();
        server.commands = hashtableCreate(&commandSetType);
        server.orig_commands = hashtableCreate(&commandSetType);
        unitTestPopulateCommandTable();
        unitTestACLInit();

        server.dbnum = 1;
        server.db = static_cast<serverDb **>(zcalloc(sizeof(serverDb *)));
        server.db[0] = static_cast<serverDb *>(zcalloc(sizeof(serverDb)));
        server.db[0]->id = 0;
        server.db[0]->keys = kvstoreCreate(&kvstoreKeysHashtableType, 0, 0);
        server.db[0]->expires = kvstoreCreate(&kvstoreExpiresHashtableType, 0, 0);
        server.db[0]->watched_keys = dictCreate(&keylistDictType);

        server.clients = listCreate();
        server.clients_to_close = listCreate();
        server.clients_pending_write = listCreate();
        server.clients_pending_read = listCreate();
        server.unblocked_clients = listCreate();
        server.ready_keys = listCreate();
        server.tracking_pending_keys = listCreate();
        server.monitors = listCreate();
        server.replicas = listCreate();
        server.pending_push_messages = listCreate();
        server.postponed_clients = listCreate();
        server.clients_waiting_acks = listCreate();
        server.clients_index = raxNew();
        server.clients_timeout_table = raxNew();
        server.errors = raxNew();
        for (int i = 0; i < COMMANDLOG_TYPE_NUM; i++) server.commandlog[i].threshold = -1;

        server.io_threads_num = 2;
        server.io_threads_fast_path = 1;
        server.io_threads_strict_offload = 1;
        server.io_batch_commands = 16;
        unitTestConnTypeInitialize();
        initSharedQueryBuf();
        testOnlyInitIOThreadQueues();
        fastpathInitThread(1);
        testOnlySetIOThreadReady(1, epoll_create1(EPOLL_CLOEXEC));
    }

    static void TearDownTestSuite() {
        fastpathFreeThread(1);
        testOnlyClearIOThreadReady(1);
        testOnlyFreeIOThreadQueues();
        unitTestDeleteEventLoop();
    }

    void SetUp() override {
        testOnlyInitIOThreadQueues();
        ASSERT_EQ(testOnlyStagedStart(), 0);
    }

    void TearDown() override {
        testOnlyStagedStop();
        freeClientsInAsyncFreeQueue();
    }

    static client *newStagedClient(int *peer) {
        int sv[2];
        EXPECT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);
        connection *conn = connCreateAccepted(connectionByType(CONN_TYPE_SOCKET), sv[0], NULL);
        conn->state = CONN_STATE_CONNECTED;
        client *c = createClient(conn);
        struct sockaddr_in sa;
        memset(&sa, 0, sizeof(sa));
        sa.sin_family = AF_INET;
        sa.sin_port = htons(40000);
        sa.sin_addr.s_addr = htonl(0x7f000001);
        EXPECT_EQ(peerIdentityFromSockaddr(&c->fp_peer, (struct sockaddr *)&sa, sizeof(sa)), C_OK);
        c->fp_local = c->fp_peer;
        EXPECT_EQ(fastpathAttach(c), C_OK);
        *peer = sv[1];
        return c;
    }

    static void send(int peer, const std::string &req) {
        EXPECT_EQ(write(peer, req.data(), req.size()), (ssize_t)req.size());
    }

    static std::string recv(int peer) {
        std::string out;
        char buf[65536];
        ssize_t n;
        while ((n = ::recv(peer, buf, sizeof(buf), MSG_DONTWAIT)) > 0) out.append(buf, n);
        return out;
    }

    static void freeStaged(client *c, int peer) {
        close(peer);
        freeClient(c);
        pollerGetNextBatch(stagedPoller(), 0);
        fastpathStagedReadPhase(1);
        fastpathStagedExecute();
        fastpathStagedFinish();
        freeClientsInAsyncFreeQueue();
    }

    /* Read on thread 1, execute on main, then the shared reply phase: the thief (slot 0) goes first, then the owner. */
    static void iterationWithThief() {
        /* The poller's collector thread posts events on its own schedule: read until something is batched. */
        for (int tries = 0; tries < 200; tries++) {
            pollerGetNextBatch(stagedPoller(), 0);
            fastpathStagedReadPhase(1);
            if (fastpathStagedStreamBatchCount() > 0) break;
            usleep(1000);
        }
        fastpathStagedExecute();
        if (!fastpathStagedRepliesPending()) {
            fastpathStagedFinish();
            return;
        }
        fastpathStagedReplyPrepare();
        fastpathStagedReplyPhase(0);
        fastpathStagedReplyPhase(1);
        fastpathStagedReplyFinish();
        EXPECT_FALSE(fastpathStagedRepliesPending());
        fastpathStagedFinish();
    }
};

/* Single-entry runs of different clients: the thief takes them from the back, the owner the rest; each client gets its
 * one reply exactly once and nothing is left in flight. */
TEST_F(FastpathSharedReplyTest, EveryRunIsDeliveredOnceWhenASecondThreadSteals) {
    const int n = 6;
    int peers[n];
    client *cs[n];
    for (int i = 0; i < n; i++) {
        cs[i] = newStagedClient(&peers[i]);
        send(peers[i], "*2\r\n$4\r\nINCR\r\n$5\r\nsr:k" + std::to_string(i) + "\r\n");
    }
    long long stolen0 = fastpathStagedRepliesStolen();
    iterationWithThief();
    EXPECT_GT(fastpathStagedRepliesStolen(), stolen0) << "the second thread took no run";
    for (int i = 0; i < n; i++) {
        EXPECT_EQ(recv(peers[i]), ":1\r\n") << "client " << i;
        EXPECT_EQ(cs[i]->fp_inflight, 0u) << "client " << i;
        EXPECT_EQ(cs[i]->commands_processed, 1u) << "client " << i;
    }
    for (int i = 0; i < n; i++) freeStaged(cs[i], peers[i]);
}

/* A client whose pipeline spans more than one batch has entries in several runs: the thief must leave it to the owner,
 * so its replies come out in order, each once. */
TEST_F(FastpathSharedReplyTest, ClientWithRunsInSeveralBatchesIsLeftToItsOwner) {
    int peer;
    client *c = newStagedClient(&peer);
    const int cmds = 40; /* more than io_batch_commands, so the pipeline is split over batches */
    std::string req, want;
    for (int i = 1; i <= cmds; i++) {
        req += "*2\r\n$4\r\nINCR\r\n$5\r\nsr:p1\r\n";
        want += ":" + std::to_string(i) + "\r\n";
    }
    send(peer, req);
    int rounds = 0;
    std::string got;
    while (got.size() < want.size() && rounds++ < 8) {
        iterationWithThief();
        got += recv(peer);
    }
    EXPECT_EQ(got, want);
    freeStaged(c, peer);
}
