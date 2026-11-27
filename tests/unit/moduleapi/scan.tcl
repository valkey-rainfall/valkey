set testmodule [file normalize tests/modules/scan.so]

start_server {tags {"modules"}} {
    r module load $testmodule

    test {Module scan keyspace} {
        # the module create a scan command with filtering which also return values
        r set x 1
        r set y 2
        r set z 3
        r hset h f v
        lsort [r scan.scan_strings]
    } {{x 1} {y 2} {z 3}}

    test {Module scan hash listpack} {
        r hmset hh f1 v1 f2 v2
        assert_encoding listpack hh
        lsort [r scan.scan_key hh]
    } {{f1 v1} {f2 v2}}

    test {Module scan hash listpack with int value} {
        r hmset hh1 f1 1
        assert_encoding listpack hh1
        lsort [r scan.scan_key hh1]
    } {{f1 1}}

    test {Module scan hash listpack skips expired fields} {
        r debug set-active-expire 0
        r del hhexp
        r hset hhexp f1 v1 f2 v2
        r hpexpire hhexp 1 FIELDS 1 f1
        wait_for_condition 50 10 {
            [r hgetall hhexp] eq {f2 v2}
        } else {
            fail "field f1 did not expire"
        }
        # f1 is expired but not reaped
        assert_equal 2 [r hlen hhexp]
        assert_encoding listpack hhexp
        set res [lsort [r scan.scan_key hhexp]]
        r debug set-active-expire 1
        set res
    } {{f2 v2}} {needs:debug}

    test {Module scan hash dict} {
        r config set hash-max-ziplist-entries 2
        r hmset hh3 f1 v1 f2 v2 f3 v3
        assert_encoding hashtable hh3
        lsort [r scan.scan_key hh3]
    } {{f1 v1} {f2 v2} {f3 v3}}

    test {Module scan zset listpack} {
        r zadd zz 1 f1 2 f2
        assert_encoding listpack zz
        lsort [r scan.scan_key zz]
    } {{f1 1} {f2 2}}

    test {Module scan zset skiplist} {
        r config set zset-max-ziplist-entries 2
        r zadd zz1 1 f1 2 f2 3 f3
        assert_encoding btree zz1
        lsort [r scan.scan_key zz1]
    } {{f1 1} {f2 2} {f3 3}}

    test {Module scan set intset} {
        r del ss
        r sadd ss 1 2
        assert_encoding intset ss
        lsort [r scan.scan_key ss]
    } {{1 {}} {2 {}}}

    test {Module scan set dict} {
        r del ssa
        r config set set-max-intset-entries 2
        r sadd ssa 1 2 ; # Created as intset
        r sadd ssa 3   ; # Converted to hashtable
        assert_encoding hashtable ssa
        lsort [r scan.scan_key ssa]
    } {{1 {}} {2 {}} {3 {}}}

    test {Module scan set listpack} {
        r del ss1
        r sadd ss1 a b c
        assert_encoding listpack ss1
        lsort [r scan.scan_key ss1]
    } {{a {}} {b {}} {c {}}}

    # ---- VM_ScanKeyRawBorrowed: borrowed (ptr,len) scan, must match native scan ----

    test {Module scan_key_raw hash listpack} {
        r del rh
        r hmset rh f1 v1 f2 v2
        assert_encoding listpack rh
        lsort [r scan.scan_key_raw rh]
    } {{f1 v1} {f2 v2}}

    test {Module scan_key_raw hash listpack with int value} {
        r del rh1
        r hmset rh1 f1 1
        assert_encoding listpack rh1
        lsort [r scan.scan_key_raw rh1]
    } {{f1 1}}

    test {Module scan_key_raw hash listpack skips expired fields} {
        r debug set-active-expire 0
        r del rhexp
        r hset rhexp f1 v1 f2 v2
        r hpexpire rhexp 1 FIELDS 1 f1
        wait_for_condition 50 10 {
            [r hgetall rhexp] eq {f2 v2}
        } else {
            fail "field f1 did not expire"
        }
        # f1 is expired but not reaped
        assert_equal 2 [r hlen rhexp]
        assert_encoding listpack rhexp
        set res [lsort [r scan.scan_key_raw rhexp]]
        r debug set-active-expire 1
        set res
    } {{f2 v2}} {needs:debug}

    test {Module scan_key_raw hash dict} {
        r del rh3
        r hmset rh3 f1 v1 f2 v2 f3 v3
        assert_encoding hashtable rh3
        lsort [r scan.scan_key_raw rh3]
    } {{f1 v1} {f2 v2} {f3 v3}}

    test {Module scan_key_raw zset listpack} {
        r del rz
        r zadd rz 1 f1 2 f2
        assert_encoding listpack rz
        lsort [r scan.scan_key_raw rz]
    } {{f1 1} {f2 2}}

    test {Module scan_key_raw zset btree} {
        r del rz1
        r zadd rz1 1 f1 2 f2 3 f3
        assert_encoding btree rz1
        lsort [r scan.scan_key_raw rz1]
    } {{f1 1} {f2 2} {f3 3}}

    test {Module scan_key_raw zset fractional score (d2string form)} {
        r del rz2
        r zadd rz2 1.5 f1 2 f2 3 f3
        assert_encoding btree rz2
        assert_equal [lsort [r zrange rz2 0 -1 withscores]] [lsort {f1 1.5 f2 2 f3 3}]
        lsort [r scan.scan_key_raw rz2]
    } {{f1 1.5} {f2 2} {f3 3}}

    test {Module scan_key_raw set intset} {
        r del rs
        r sadd rs 1 2
        assert_encoding intset rs
        lsort [r scan.scan_key_raw rs]
    } {{1 {}} {2 {}}}

    test {Module scan_key_raw set dict} {
        r del rsa
        r sadd rsa 1 2 ; # Created as intset
        r sadd rsa 3   ; # Converted to hashtable
        assert_encoding hashtable rsa
        lsort [r scan.scan_key_raw rsa]
    } {{1 {}} {2 {}} {3 {}}}

    test {Module scan_key_raw set listpack} {
        r del rs1
        r sadd rs1 a b c
        assert_encoding listpack rs1
        lsort [r scan.scan_key_raw rs1]
    } {{a {}} {b {}} {c {}}}

    test {Module scan_key_raw unsupported key type returns empty} {
        # VM_ScanKeyRawBorrowed returns 0 with errno=EINVAL for a wrong-type key,
        # so the command's scan loop terminates immediately and replies with an
        # empty array rather than looping forever.
        r del rstr rlist
        r set rstr hello
        r rpush rlist a b c
        assert_equal {} [r scan.scan_key_raw rstr]
        assert_equal {} [r scan.scan_key_raw rlist]
    }

    # Adds members one at a time until the member table of a btree zset reports
    # a rehash (DEBUG HTSTATS-KEY; the probe does not step it). Returns the count.
    proc zset_rehashing {key from} {
        for {set i $from} {$i < $from + 60000} {incr i} {
            r zadd $key $i "m:$i"
            if {[string match {*rehashing yes*} [r debug htstats-key $key full]]} {
                return [expr {$i + 1}]
            }
        }
        fail "no rehash started on $key after [expr {$i - $from}] adds"
    }

    test {Module scan_key with a callback that mutates a rehashing zset} {
        # The callback runs inside the table scan, which now pauses
        # the rehash (as hashtableScan does). The ScanKey contract says deleting
        # the current element is safe, so a delete must not move entries under
        # the emit loop nor let a deleted member be handed to the callback again.
        # scan.scan_key_mutate replies with an error when a del callback meets a
        # member that is already gone (a double visit of a deleted slot).
        foreach start {300 2000} {
            r del zm
            set elements {}
            for {set i 0} {$i < $start} {incr i} { lappend elements $i "m:$i" }
            r zadd zm {*}$elements
            set n [zset_rehashing zm $start]
            assert_encoding btree zm
            # Update the current member's score. The table neither grows nor
            # shrinks and the rehash is paused, so every member is visited once.
            set calls [r scan.scan_key_mutate zm update]
            assert_equal $n $calls
            assert_equal $n [r zcard zm]
            for {set i 0} {$i < $n} {incr i} { assert_equal [expr {$i + 1}] [r zscore zm "m:$i"] }
            # Add a member per member: the table grows under the scan. Allowed to
            # visit new members too (SCAN may return more), so just no crash and
            # every original member keeps a twin with the same score.
            set n [zset_rehashing zm $n]
            r scan.scan_key_mutate zm add
            assert_morethan_equal [r zcard zm] [expr {2 * $n}]
            for {set i 0} {$i < $n} {incr i} { assert_equal [r zscore zm "m:$i"] [r zscore zm "m:$i+"] }
            # Delete the current member. A member named keep is never deleted, so
            # the key survives and the reply is the callback count (not an error).
            # Every member present for the whole scan is visited, so only keep is left.
            r zadd zm 0 keep
            assert {[r scan.scan_key_mutate zm del] > 0}
            assert_equal 0 [r zscore zm keep]
            assert_equal 1 [r zcard zm]
        }
        # A large set: deleting under the scan takes the table through a shrink.
        r del zm
        set elements {}
        for {set i 0} {$i < 20000} {incr i} { lappend elements $i "m:$i" }
        r zadd zm {*}$elements
        set n [zset_rehashing zm 20000]
        r zadd zm 0 keep
        assert {[r scan.scan_key_mutate zm del] > 0}
        assert_equal 0 [r zscore zm keep]
        assert_equal 1 [r zcard zm]
    } {} {needs:debug}

    test "Unload the module - scan" {
        assert_equal {OK} [r module unload scan]
    }
}

# The member table keeps entries that do not fit their bucket, its overflow buckets or the spill
# table in a stash. With a fixed hash-seed, these 200 members share the low 24 bits of their hash,
# so they share home bucket 0 of every table with up to 256 home buckets: the primary bucket and
# the spill bucket hold 18 each, the rest is stashed. (Found by brute force over "c:<n>" with
# siphash and the seed sha256("n1stash")[0..15], as the server derives it.)
set stash_members {
    c:36 c:280 c:391 c:924 c:1159 c:1378 c:1803 c:1829 c:2094 c:2140 c:2701 c:3092 c:3669 c:3709
    c:3737 c:3798 c:4249 c:4264 c:4751 c:5052 c:5446 c:5633 c:5676 c:5954 c:6076 c:6172 c:6200
    c:6529 c:6535 c:7006 c:7247 c:7342 c:7575 c:7710 c:7751 c:8506 c:9111 c:9265 c:9330 c:9931
    c:10283 c:11084 c:11121 c:11357 c:11403 c:11554 c:11590 c:11709 c:11714 c:11899 c:12009
    c:12399 c:12458 c:13299 c:13396 c:13604 c:13749 c:13918 c:14932 c:14980 c:15493 c:16068
    c:16078 c:16105 c:16123 c:16383 c:16654 c:16700 c:16770 c:16977 c:17450 c:17630 c:17980
    c:18788 c:19481 c:19519 c:19745 c:19814 c:20102 c:20460 c:20471 c:21663 c:22015 c:22455
    c:22864 c:22959 c:23010 c:23573 c:23685 c:23815 c:23874 c:23942 c:24228 c:24461 c:24977
    c:25088 c:25640 c:26084 c:26138 c:26654 c:26732 c:26854 c:26995 c:27830 c:27949 c:28148
    c:28924 c:29165 c:29577 c:29870 c:30322 c:30695 c:31536 c:31807 c:32093 c:32232 c:32409
    c:32487 c:32531 c:32618 c:32950 c:32987 c:33066 c:33595 c:33669 c:33965 c:34194 c:34882
    c:34920 c:35063 c:35211 c:35231 c:35303 c:35805 c:35982 c:36821 c:37096 c:37671 c:37704
    c:37915 c:38204 c:38374 c:38691 c:38754 c:39728 c:39778 c:39993 c:40596 c:40679 c:40918
    c:41486 c:41516 c:41629 c:41705 c:42472 c:42758 c:42863 c:42956 c:43758 c:44152 c:44557
    c:44640 c:44952 c:45217 c:46546 c:46828 c:47040 c:47138 c:47294 c:47396 c:47783 c:47836
    c:48117 c:48147 c:49003 c:49084 c:50294 c:50438 c:50662 c:50821 c:51189 c:51515 c:52039
    c:52120 c:52161 c:52233 c:52360 c:52395 c:52434 c:52601 c:52721 c:53477 c:53713 c:54300
    c:54354 c:54388 c:54537 c:54702 c:54836 c:55859
}

start_server {tags {"modules"} overrides {hash-seed n1stash}} {
    r module load $testmodule

    test {Module scan_key with a deleting callback visits every stashed member} {
        # A delete moves the last stash entry into the hole. The scan walks the
        # stash from its end, so the moved entry was already visited: every
        # member present for the whole scan is handed to the callback, and the
        # deleting scan leaves only keep.
        r del zm
        set elements {}
        set i 0
        foreach m $stash_members { lappend elements $i $m; incr i }
        r zadd zm {*}$elements
        r zadd zm 0 keep
        assert_encoding btree zm
        set calls [r scan.scan_key_mutate zm del]
        assert_morethan_equal $calls [expr {[llength $stash_members] + 1}]
        assert_equal 0 [r zscore zm keep]
        assert_equal 1 [r zcard zm]
    }

    test "Unload the module - scan (fixed hash seed)" {
        assert_equal {OK} [r module unload scan]
    }
}