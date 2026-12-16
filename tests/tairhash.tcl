set testmodule [file normalize your_path/tairhash_module.so]

# The suite runs under both the Redis and the Valkey test harness; Valkey renamed redis_deferring_client.
if {[llength [info commands valkey_deferring_client]]} {
    interp alias {} tairhash_deferring_client {} valkey_deferring_client
} else {
    interp alias {} tairhash_deferring_client {} redis_deferring_client
}

# With active expiry off, a write of each kind to a key whose field has expired, so that the
# write first deletes the field. Each key's write is the first to find its field expired.
proc write_over_expired_fields {client} {
    $client del nx mset setver
    foreach key {nx mset setver} {
        $client exhset $key f old PX 100
    }
    $client exhset setver v 1
    after 300
    assert_equal 1 [$client exhsetnx nx f new]
    assert_equal OK [$client exhmset mset f new]
    assert_equal 1 [$client exhsetver setver v 9]
}

proc assert_written_over_expired_fields {client} {
    assert_equal new [$client exhget nx f]
    assert_equal new [$client exhget mset f]
    assert_equal 9 [$client exhver setver v]
}

# Fields whose expire an increment computes from a relative or absolute TTL, or KEEPTTL keeps from
# an earlier write, each 100 seconds away, and one whose TTL EXHPERSIST removed.
proc write_kept_expires {client key} {
    $client del $key
    $client exhincrby $key n 1 PX 100000
    $client exhincrbyfloat $key f 1.5 PX 100000
    $client exhincrby $key a 1 PXAT [expr {[clock milliseconds] + 100000}]
    $client exhincrby $key kn 1 PX 100000
    $client exhincrby $key kn 1 KEEPTTL
    $client exhincrbyfloat $key kf 1.5 PX 100000
    $client exhincrbyfloat $key kf 1.5 KEEPTTL
    $client exhset $key s v PX 100000
    $client exhset $key s v2 KEEPTTL
    $client exhset $key p v PX 100000
    assert_equal 1 [$client exhpersist $key p]
}

proc assert_kept_expires {client key} {
    set wrong {}
    foreach field {n f a kn kf s} {
        set ttl [$client exhpttl $key $field]
        if {$ttl <= 90000 || $ttl > 100000} {
            lappend wrong "$field $ttl"
        }
    }
    set ttl [$client exhpttl $key p]
    if {$ttl != -1} {
        lappend wrong "p $ttl"
    }
    if {[llength $wrong]} {
        fail "fields whose TTL in ms is not the one they were left with: [join $wrong {, }]"
    }
}

start_server {tags {"tairhash"} overrides {bind 0.0.0.0}} {
    r module load $testmodule

    proc create_big_tairhash {key item} {
        r del $key
        for {set j 0} {$j < $item} {incr j} {
            r exhset $key $j $j
        }
    }

    proc create_big_tairhash_with_expire {key item expire} {
        r del $key
        for {set j 0} {$j < $item} {incr j} {
            r exhset $key $j $j ex $expire
        }
    }

    proc __consume_subscribe_messages {client type channels} {
        set numsub -1
        set counts {}

        for {set i [llength $channels]} {$i > 0} {incr i -1} {
            set msg [$client read]
            assert_equal $type [lindex $msg 0]

            # when receiving subscribe messages the channels names
            # are ordered. when receiving unsubscribe messages
            # they are unordered
            set idx [lsearch -exact $channels [lindex $msg 1]]
            if {[string match "*unsubscribe" $type]} {
                assert {$idx >= 0}
            } else {
                assert {$idx == 0}
            }
            set channels [lreplace $channels $idx $idx]

            # aggregate the subscription count to return to the caller
            lappend counts [lindex $msg 2]
        }

        # we should have received messages for channels
        assert {[llength $channels] == 0}
        return $counts
    }

    # Objects handed to the lazyfree thread so far; older servers report only the pending count.
    proc lazyfree_total {} {
        set total 0
        foreach field {lazyfreed_objects lazyfree_pending_objects} {
            set value [s $field]
            if {$value ne ""} {
                incr total $value
            }
        }
        return $total
    }

    proc psubscribe {client channels} {
        $client psubscribe {*}$channels
        __consume_subscribe_messages $client psubscribe $channels
    }

    test {Exhset/exhget basic} {
        r del tairhashkey

        catch {r exhset tairhashkey field val xxxx} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        catch {r exhset tairhashkey field} err
        assert_match {*ERR*wrong*number*of*arguments*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val
    }

    test {Exhset/exhget NX/XX} {
        r del tairhashkey

        catch {r exhset tairhashkey field val XX NX} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set ret_val [r exhset tairhashkey field val1 Nx]
        assert_equal -1 $ret_val

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set ret_val [r exhset tairhashkey field_nx val Nx]
        assert_equal 1 $ret_val

        set ret_val [r exhget tairhashkey field_nx]
        assert_equal val $ret_val

        r del tairhashkey

        set ret_val [r exhset tairhashkey field_nx val Xx]
        assert_equal -1 $ret_val

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set ret_val [r exhset tairhashkey field_nx val1]
        assert_equal 1 $ret_val

        set ret_val [r exhget tairhashkey field_nx]
        assert_equal val1 $ret_val

        set ret_val [r exhset tairhashkey field_nx val2 XX]
        assert_equal 0 $ret_val

        set ret_val [r exhget tairhashkey field_nx]
        assert_equal val2 $ret_val
    }

    test {Exhset/exhget EX/EXAT/PX/PXAT with active expire } {
        r del tairhashkey

        catch {r exhset tairhashkey field val EX noint} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field val EX -1} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field val PX noint} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field val EXAT noint} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field val PXAT noint} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        catch {r exhset tairhashkey field val EX 3 EXAT 10} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set new_field [r exhset tairhashkey field val EX 1]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field val2 EX 2]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val

        wait_for_condition 100 50 {
            [r exists tairhashkey] == 0
        } else {
            fail "tairhashkey was not actively expired"
        }

        set ret_val [r exhget tairhashkey field]
        assert_equal "" $ret_val

        set new_field [r exhset tairhashkey field val PX 1000]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field val2 PX 2000]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val

        after 1000

        set ret_val [r exists tairhashkey]
        assert_equal 1 $ret_val

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val

        wait_for_condition 100 50 {
            [r exists tairhashkey] == 0
        } else {
            fail "tairhashkey was not actively expired"
        }

        set ret_val [r exhget tairhashkey field]
        assert_equal "" $ret_val
    }

    test {Exhset/exhget EX/EXAT/PX/PXAT with same time } {
        r del tairhashkey

        set abtime [expr [clock seconds] + 3]
        assert_equal 1 [r exhset tairhashkey field1 val EXAT $abtime]
        assert_equal 1 [r exhdel tairhashkey field1 ]
        assert_equal 1 [r exhset tairhashkey field1 val EXAT $abtime]
        assert_equal 1 [r exhset tairhashkey field2 val EXAT $abtime]
        assert_equal 1 [r exhdel tairhashkey field2 ]
        assert_equal 1 [r exhset tairhashkey field2 val EXAT $abtime]
        assert_equal 1 [r exhset tairhashkey field3 val EXAT $abtime]
        assert_equal 1 [r exhdel tairhashkey field3 ]
        assert_equal 1 [r exhset tairhashkey field3 val EXAT $abtime]
        assert_equal 3 [r exhlen tairhashkey]
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }
    }

    test {Exhset/exhget VER/ABS } {
        r del tairhashkey

        catch {r exhset tairhashkey field val VER 3 ABS 10} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set new_field [r exhset tairhashkey field val ver 99999]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        catch {r exhset tairhashkey field val2 ver 99999} err
        assert_match {*ERR*update*version*is*stale*} $err

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field val2 ver 1]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val

        set new_field [r exhset tairhashkey field val2 ver 2]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val

        set new_field [r exhset tairhashkey field val3 ABS 1]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val3 $ret_val

        set new_field [r exhset tairhashkey field val4 ver 1]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val4 $ret_val

        r del tairhashkey

        set new_field [r exhset tairhashkey field val ABS 9999]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        catch {r exhset tairhashkey field val2 ver 1} err
        assert_match {*ERR*update*version*is*stale*} $err

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field val2 ver 9999]
        assert_equal 0 $new_field

        set ret_val [r exhget tairhashkey field]
        assert_equal val2 $ret_val
    }

    test {Active expire basic} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 1]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field2 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field2]
        assert_equal val $ret_val

        after 1000

        set h_len [r exhlen tairhashkey]
        assert {$h_len <= 2 && $h_len >=1 }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val
    }

    test {Active expire in multi db} {
        r select 0
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 1]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field2 val EX 3]
        assert_equal 1 $new_field

        r select 9
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 1]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field2 val EX 3]
        assert_equal 1 $new_field

        r select 15
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 1]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        set new_field [r exhset tairhashkey field2 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field2]
        assert_equal val $ret_val

        after 2000
        r select 0

        set h_len [r exhlen tairhashkey]
        assert {$h_len <= 2 && $h_len >=1 }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        r select 9
        set h_len [r exhlen tairhashkey]
        assert {$h_len <= 2 && $h_len >=1 }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        r select 15
        set h_len [r exhlen tairhashkey]
        assert {$h_len <= 2 && $h_len >=1 }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        r select 0
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

        r select 9
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

        r select 15
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val
    }

    test {Active expire with repeat fields} {
        r select 8
        r del tairhashkey
        r exhset tairhashkey f v ex 1
        r exhset tairhashkey f v ex 1
        r exhset tairhashkey f v ex 1

        assert_equal 1 [r exhlen tairhashkey]

        wait_for_condition 100 50 {
            [r exists tairhashkey] == 0
        } else {
            fail "tairhashkey was not actively expired"
        }
        set info [r exhexpireinfo]
        assert { [string match "*db: 8, active_expired_fields: 1*" $info] }
    }

    test {Active expire frees emptied keys synchronously} {
        # A free effort of 0 tells the server to always free a value asynchronously, which an emptied TairHash must not request.
        set prev [lindex [r config get lazyfree-lazy-server-del] 1]
        r config set lazyfree-lazy-server-del yes
        r del emptiedkey
        set before [lazyfree_total]

        r exhset emptiedkey field val px 100
        wait_for_condition 50 100 {
            [r exists emptiedkey] == 0
        } else {
            fail "emptiedkey was not actively expired"
        }
        assert_equal $before [lazyfree_total]
        r config set lazyfree-lazy-server-del $prev
    }

    test {Async flushall/flushdb/unlink} {
        create_big_tairhash_with_expire k1 10000 100
        create_big_tairhash_with_expire k2 10000 100
        create_big_tairhash_with_expire k3 10000 100

        r flushall async 

        assert_equal 0 [r dbsize]

        r select 8
        create_big_tairhash_with_expire k1 100000 100
        create_big_tairhash_with_expire k2 100000 100
        create_big_tairhash_with_expire k3 100000 100

        r flushdb async

        assert_equal 0 [r dbsize]

        create_big_tairhash_with_expire k1 100000 100
        create_big_tairhash_with_expire k2 100000 100
        create_big_tairhash_with_expire k3 100000 100

        r unlink k1
        r unlink k2
        r unlink k3

        assert_equal 0 [r dbsize]
    }

    proc expire_info_field {name} {
        if {![regexp "$name:(\[^\r\n\]+)" [r exhexpireinfo] -> value]} {
            fail "exhexpireinfo has no $name"
        }
        return $value
    }

    proc expiring_keys {} {
        return [expire_info_field tair_hash_expiring_keys]
    }

    proc scan_calls {} {
        if {[regexp {cmdstat_scan:calls=([0-9]+)} [r info commandstats] -> calls]} {
            return $calls
        }
        return 0
    }

    test {Exhexpireinfo reports the expire mode} {
        assert {[expire_info_field tair_hash_active_expire_mode] in {scan sort slab}}
    }

    test {Exhexpireinfo counts the keys with expiring fields} {
        r flushall
        # Hashes that earlier tests freed on the lazy-free thread stay counted until it frees them.
        wait_for_condition 50 100 {
            [expiring_keys] == 0
        } else {
            fail "flushed keys are still counted"
        }
        r exhset nottl f v
        assert_equal 0 [expiring_keys]

        r exhset k1 f1 v ex 100
        r exhset k1 f2 v ex 100
        r exhset k2 f v px 100000
        assert_equal 2 [expiring_keys]

        r exhpersist k2 f
        assert_equal 1 [expiring_keys]
        r exhset k2 f v ex 100
        r exhdel k2 f
        assert_equal 1 [expiring_keys]

        r exhset k3 f v ex 100
        r del k3
        assert_equal 1 [expiring_keys]

        r rename k1 k1renamed
        assert_equal 1 [expiring_keys]
        r debug reload
        # The server can free the dataset it replaced on the lazy-free thread, which uncounts it later.
        wait_for_condition 50 100 {
            [expiring_keys] == 1
        } else {
            fail "reloaded keys are not counted once"
        }

        r exhset passive f v px 50
        after 100
        assert_equal {} [r exhget passive f]
        assert_equal 1 [expiring_keys]

        r flushall
        wait_for_condition 50 100 {
            [expiring_keys] == 0
        } else {
            fail "flushed keys are still counted"
        }
    }

    test {Exhexpireinfo counts a key freed on a lazy-free thread} {
        r flushall
        create_big_tairhash_with_expire big 1000 100
        assert_equal 1 [expiring_keys]
        r unlink big
        wait_for_condition 50 100 {
            [expiring_keys] == 0
        } else {
            fail "unlinked key is still counted"
        }

        create_big_tairhash_with_expire big 1000 100
        r flushall async
        wait_for_condition 50 100 {
            [expiring_keys] == 0
        } else {
            fail "keys flushed asynchronously are still counted"
        }
    }

    test {Active expire scans only while a field can expire} {
        r flushall
        for {set j 0} {$j < 100} {incr j} {
            r set plain$j v
        }
        r exhset nottl f v
        r config resetstat
        # Two active expire periods.
        after 2100
        assert_equal 0 [scan_calls]

        r exhset expiring f v px 300
        wait_for_condition 50 100 {
            [r exists expiring] == 0
        } else {
            fail "expiring was not actively expired"
        }
        assert_equal 0 [expiring_keys]
        if {[expire_info_field tair_hash_active_expire_mode] eq "scan"} {
            assert {[scan_calls] > 0}
        } else {
            assert_equal 0 [scan_calls]
        }

        r config resetstat
        after 2100
        assert_equal 0 [scan_calls]
    }

    test {Rename with active expire} {
        r flushall
        create_big_tairhash_with_expire exk1 10 2
        create_big_tairhash_with_expire exk2 10 2
        create_big_tairhash_with_expire exk3 10 2

        assert_equal 3 [r dbsize]

        r rename exk1 exk1_1
        r rename exk2 exk2_2

        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            fail "keys were not actively expired"
        }
    }

    test {Move with active expire} {
        r select 8
        r flushall
        create_big_tairhash_with_expire exk1 10 2
        create_big_tairhash_with_expire exk2 10 2
        create_big_tairhash_with_expire exk3 10 2

        assert_equal 3 [r dbsize]

        r move exk1 9
        r move exk2 9

        assert_equal 1 [r dbsize]

        r select 9
        assert_equal 2 [r dbsize]

        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            fail "keys were not actively expired"
        }
        r select 8
        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            fail "keys were not actively expired"
        }
    }

    test {RESTORE under another name tracks the new name} {
        r select 11
        r del rk rk2
        r exhset rk f1 v EX 100
        r exhset rk f2 v PX 300
        r restore rk2 0 [r dump rk]
        # The copy's expire index entries must be found under its own name.
        assert_equal 1 [r exhdel rk2 f1]
        assert_equal 1 [r exhdel rk f1]
        # Reuse the source name for another type; active expire must still reach the copy.
        r del rk
        r set rk str
        wait_for_condition 50 100 {
            [r exists rk2] == 0
        } else {
            fail "rk2 was not actively expired"
        }
        assert_equal str [r get rk]
        r del rk
        r select 8
    }

    test {Rename and move keys of other types} {
        r select 11
        r del strkey strkey2
        r set strkey val
        r rename strkey strkey2
        r move strkey2 12
        assert_equal 0 [r exists strkey2]
        r select 12
        assert_equal val [r get strkey2]
        r del strkey2
        r select 8
    }

    test {Writes to expiring fields after RENAME and MOVE} {
        r select 11
        r del rmk rmk2 rmk3
        r exhset rmk f1 v EX 100
        r exhset rmk f2 v EX 200
        r rename rmk rmk2
        assert_equal 1 [r exhdel rmk2 f1]
        assert_equal 1 [r exhexpire rmk2 f2 300]
        r move rmk2 12
        r select 12
        assert_equal 1 [r exhexpire rmk2 f2 400]
        assert_equal 1 [r exhdel rmk2 f2]
        assert_equal 0 [r exists rmk2]

        # RENAME onto a TairHash that has expiring fields of its own.
        r select 11
        r exhset rmk f v EX 100
        r exhset rmk3 g v EX 50
        r rename rmk rmk3
        assert_equal {} [r exhget rmk3 g]
        assert_equal 1 [r exhdel rmk3 f]
        assert_equal 0 [r exists rmk3]
        r select 8
    }

    test {Rename a key without expiring fields, then delete it} {
        r select 11
        r del renkey renkey2
        r exhset renkey f1 v
        r rename renkey renkey2
        # The rename must not leave a pending rename behind for the next keyspace event.
        r del renkey2
        assert_equal PONG [r ping]
        r select 8
    }

    test {Active expire after renaming a key without expiring fields} {
        r select 11
        r del renkey renkey2
        r exhset renkey f1 v
        r rename renkey renkey2
        r exhset renkey2 f2 v px 200

        # EXHLEN neither triggers nor filters expiration, so only active expire can bring it to 1.
        wait_for_condition 50 100 {
            [r exhlen renkey2] == 1
        } else {
            fail "field set after rename was not actively expired"
        }
        r del renkey2
        r select 8
    }

    test {Active expire rdb} {
        r del tairhashkey

        r select 0
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 9
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 15
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val
        
        r bgsave
        waitForBgsave r
        r debug reload

        r select 0
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 9
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 15
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 0
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        r select 9
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val

        r select 15
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field1]
        assert_equal "" $ret_val
    }

    # test {Swapdb in rdb save and load} {
    #     r select 7
    #     r del tairhashkey
    #     create_big_tairhash_with_expire tairhashkey 10 2
        
    #     r swapdb 7 13
    #     r swapdb 13 14 

    #     r select 14
    #     assert_equal 1 [r dbsize]

    #     r select 7
    #     assert_equal 0 [r dbsize]

    #     r bgsave
    #     waitForBgsave r
    #     r debug reload

    #     r select 14
    #     assert_equal 1 [r dbsize]

    #     after 3000

    #     assert_equal 0 [r dbsize]
    # }

    test {Active expire aof} {
        r config set aof-use-rdb-preamble no

        r select 0
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 9
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 15
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val EX 3]
        assert_equal 1 $new_field

        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof

        r select 0
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 9
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 15
        set ret_val [r exhget tairhashkey field1]
        assert_equal val $ret_val

        r select 0
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

        r select 9
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

        r select 15
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }

        set ret_val [r exhget tairhashkey field3]
        assert_equal "" $ret_val

    }

    test {Exhlen} {
        r del tairhashkey

        set h_len [r exhlen tairhashkey]
        assert_equal 0 $h_len

        set new_field [r exhset tairhashkey field1 val]
        assert_equal 1 $new_field

        set new_field [r exhset tairhashkey field1 val2]
        assert_equal 0 $new_field

        set h_len [r exhlen tairhashkey]
        assert_equal 1 $h_len

        set new_field [r exhset tairhashkey field2 val]
        assert_equal 1 $new_field

        set h_len [r exhlen tairhashkey]
        assert_equal 2 $h_len

        set new_field [r exhset tairhashkey field3 val PX 100]
        assert_equal 1 $new_field

        after 100

        set h_len [r exhlen tairhashkey]
        assert_equal 3 $h_len
    }

    # MEMORY USAGE reports allocator sizes only where the server has RedisModule_MallocSize
    # (Redis 6.0+, Valkey); older servers get an estimate.
    if {[lindex [split [s redis_version] .] 0] >= 6} {
        test {A hash without expiring fields allocates no expire index} {
            r del plain ttl
            r exhset plain f v
            r exhset ttl f v ex 1000
            r exhpersist ttl f
            # The index, once allocated, is dominated by a 64-level skiplist header (~1KB).
            assert_morethan [expr {[r memory usage ttl] - [r memory usage plain]}] 1000
        }

        test {MEMORY USAGE tracks the allocator} {
            # Without and with a TTL on the fields: a field with a TTL is in the expire index as well.
            foreach ttl {{} {EX 100000}} {
                r flushall
                # Valkey frees FLUSHALL on a background thread by default, which would offset used_memory.
                wait_for_condition 50 100 {
                    [s lazyfree_pending_objects] == 0
                } else {
                    fail "FLUSHALL was not freed"
                }
                # Compare growth between two sizes of the hash, so one-off server allocations (such as
                # the client's query buffer) land on neither side.
                for {set i 0} {$i < 2000} {incr i} {
                    r exhset big field:$i [string repeat x 12] {*}$ttl
                }
                set used_before [s used_memory]
                set reported_before [r memory usage big]
                for {set i 2000} {$i < 4000} {incr i} {
                    r exhset big field:$i [string repeat x 12] {*}$ttl
                }
                set allocated [expr {[s used_memory] - $used_before}]
                set reported [expr {[r memory usage big] - $reported_before}]
                assert_lessthan [expr {abs($reported - $allocated)}] [expr {$allocated / 10}]
            }
        }
    }

    test {Field values grow and shrink in place and across reallocation, also while rehashing} {
        r del k
        set want [dict create]
        # Enough fields that the table is rehashing while values are resized.
        for {set i 0} {$i < 600} {incr i} {
            dict set want f$i [string repeat a [expr {$i % 7}]]
            r exhset k f$i [dict get $want f$i]
            if {$i % 3 == 0} {
                set resized f[expr {$i / 2}]
                dict set want $resized [string repeat b [expr {($i * 37) % 300}]]
                r exhset k $resized [dict get $want $resized]
            }
        }
        for {set round 0} {$round < 3} {incr round} {
            foreach len {0 1 13 64 200 3 1000 2} {
                dict set want f17 [string repeat c $len]
                r exhset k f17 [string repeat c $len]
                assert_equal $len [r exhstrlen k f17]
                assert_equal [string repeat c $len] [r exhget k f17]
            }
        }
        assert_equal 600 [r exhlen k]
        set digest [r debug digest-value k]
        # Every field holds the last value written to it, before and after a reload.
        foreach reload {0 1} {
            if {$reload} {
                r debug reload
                assert_equal $digest [r debug digest-value k]
            }
            set got [r exhgetall k]
            assert_equal 1200 [llength $got]
            dict for {f v} $want {
                assert_equal $v [dict get $got $f]
            }
        }
    }

    test {Exhscan returns every field across rehashing} {
        r del k
        # 250 fields fill a table of 256 buckets; the writes between scan calls make it grow to 512
        # after a few calls, and it then rehashes incrementally for most of the scan.
        for {set i 0} {$i < 250} {incr i} {
            r exhset k f$i v$i
        }
        set seen {}
        set cursor 0
        set i 250
        while 1 {
            set reply [r exhscan k $cursor COUNT 10]
            set cursor [lindex $reply 0]
            foreach {f v} [lindex $reply 1] {
                dict set seen $f $v
            }
            r exhset k f$i v$i
            r exhset k f[expr {$i + 1}] v[expr {$i + 1}]
            incr i 2
            if {$cursor == 0} break
        }
        assert {$i > 262}
        for {set j 0} {$j < 250} {incr j} {
            assert_equal v$j [dict get $seen f$j]
        }
    }

    test {A value that grows or shrinks keeps the field's TTL and version} {
        r del gk
        r exhset gk f [string repeat a 10] EX 1000
        r exhset gk f [string repeat b 3000] KEEPTTL
        assert {[r exhttl gk f] >= 990}
        assert_equal 2 [r exhver gk f]
        r exhset gk f [string repeat c 5] KEEPTTL
        assert {[r exhttl gk f] >= 990}
        assert_equal [string repeat c 5] [r exhget gk f]
        # Without KEEPTTL a write clears the TTL, whatever the new size.
        r exhset gk f [string repeat d 4000]
        assert_equal -1 [r exhttl gk f]
        r del gk
    }

    test {Binary and empty names and values survive RDB and AOF rewrite} {
        r del bk
        r exhset bk "" empty-name
        r exhset bk empty-value ""
        r exhset bk "a\x00b" "c\x00d" EX 1000
        set want [lsort [r exhgetall bk]]
        r debug reload
        assert_equal $want [lsort [r exhgetall bk]]
        r config set aof-use-rdb-preamble no
        r config set appendonly yes
        waitForBgrewriteaof r
        r debug loadaof
        assert_equal $want [lsort [r exhgetall bk]]
        assert {[r exhttl bk "a\x00b"] >= 990}
        r config set appendonly no
        r config set aof-use-rdb-preamble yes
        r del bk
    }

    test {A large hash stays consistent under interleaved updates and deletes} {
        r del k
        for {set i 0} {$i < 5000} {incr i} {
            r exhset k f$i $i
        }
        for {set i 0} {$i < 5000} {incr i 2} {
            r exhdel k f$i
        }
        for {set i 1} {$i < 5000} {incr i 4} {
            r exhset k f$i [string repeat x 100]
        }
        assert_equal 2500 [r exhlen k]
        assert_equal 2500 [llength [r exhkeys k]]
        assert_equal "" [r exhget k f0]
        assert_equal 3 [r exhget k f3]
        assert_equal [string repeat x 100] [r exhget k f1]
    }

    test {Exhdelwithver} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field1 val]
        assert_equal 1 $new_field

        set new_field [r exhset tairhashkey field2 val]
        assert_equal 1 $new_field

        set new_field [r exhset tairhashkey field3 val]
        assert_equal 1 $new_field
        set del_num [r exhdelwithver tairhashkey field1 0 field2 1 field3 2]
        assert_equal 2 $del_num

        assert_equal 1 [r exhexists tairhashkey field3]
    }

    test {Exhexists} {
        r del tairhashkey

        set exist_num [r exhexists tairhashkey field]
        assert_equal 0 $exist_num

        set new_field [r exhset tairhashkey field1 val]
        assert_equal 1 $new_field

        set exist_num [r exhexists tairhashkey field1]
        assert_equal 1 $exist_num

        set new_field [r exhset tairhashkey field2 val PX 100]
        assert_equal 1 $new_field

        after 200

        set exist_num [r exhexists tairhashkey field2]
        assert_equal 0 $exist_num
    }

    test {Exhstrlen} {
        r del tairhashkey

        set str_len [r exhstrlen tairhashkey field2]
        assert_equal 0 $str_len

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set str_len [r exhstrlen tairhashkey field]
        assert_equal 3 $str_len

        set str_len [r exhstrlen tairhashkey field2]
        assert_equal 0 $str_len
    }

    test {Exhincrby} {
        r del tairhashkey

        catch {r exhincrby tairhashkey field} err
        assert_match {*ERR*wrong*number*of*arguments*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        catch {r exhincrby tairhashkey field 3 XX} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        catch {r exhincrby tairhashkey field val} err
        assert_match {*ERR*value*is*not*an*integer*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set incr_val 9
        set new_cnt [r exhincrby tairhashkey field $incr_val]
        assert_equal $incr_val $new_cnt

        set new_field [r exhset tairhashkey field2 val]
        assert_equal 1 $new_field

        catch {r exhincrby tairhashkey field2 $incr_val} err
        assert_match {*ERR*value*is*not*an*integer*} $err
    }

    test {Exhincrby with boundary} {
        r del tairhashkey

        catch {r exhincrby tairhashkey f1 1 max } e
        assert_match {*ERR*syntax*error*} $e

        catch {r exhincrby tairhashkey f1 1 max xxx} e
        assert_match {ERR*not an integer*} $e

        catch {r exhincrby tairhashkey f2 1 min xxx} e
        assert_match {ERR*not an integer*} $e

        assert_equal 0 [r exhexists tairhashkey f1]
        assert_equal 0 [r exhexists tairhashkey f2]

        catch {r exhincrby tairhashkey f1 1 min 10 max 1} e
        assert_match {ERR*min value is bigger than max*} $e
        assert_equal 0 [r exhexists hash f1]

        catch {r exhincrby tairhashkey f1 11 min 1 max 10} e
        assert_match {ERR*increment or decrement would overflow*} $e
        assert_equal 0 [r exhexists hash f1]

        assert_equal 3 [r exhincrby tairhashkey f1 3 min 1 max 10]
        assert_equal -5 [r exhincrby tairhashkey f1 -8 min -5 max 10]
    }

    test {Exhincrbyfloat} {
        r del tairhashkey

        catch {r exhincrbyfloat tairhashkey field val} err
        assert_match {*ERR*value*is*not*an*float*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        catch {r exhincrbyfloat tairhashkey field 3.0 XX} err
        assert_match {*ERR*syntax*error*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        set float_incr_val 0.9
        set new_cnt [r exhincrbyfloat tairhashkey field $float_incr_val]
        assert_equal $float_incr_val $new_cnt

        set new_field [r exhset tairhashkey field2 val]
        assert_equal 1 $new_field

        catch {r exhincrbyfloat tairhashkey field2 $float_incr_val} err
        assert_match {*ERR*value*is*not*an*float*} $err
    }

    test {Exhincrbyfloat with boundary} {
        r del tairhashkey

        catch {r exhincrbyfloat tairhashkey f1 1.1 max } e
        assert_match {*ERR*syntax*error*} $e

        catch {r exhincrbyfloat tairhashkey f1 1.1 max xxx} e
        assert_match {ERR*not a float*} $e

        catch {r exhincrbyfloat tairhashkey f2 1.1 min xxx} e
        assert_match {ERR*not a float*} $e

        assert_equal 0 [r exhexists tairhashkey f1]
        assert_equal 0 [r exhexists tairhashkey f2]

        catch {r exhincrbyfloat tairhashkey f1 1.1 min 10.1 max 1.1} e
        assert_match {ERR*min value is bigger than max*} $e
        assert_equal 0 [r exhexists hash f1]

        catch {r exhincrbyfloat tairhashkey f1 11.1 min 1.1 max 10.1} e
        assert_match {ERR*increment or decrement would overflow*} $e
        assert_equal 0 [r exhexists hash f1]

        assert_equal 3.1 [r exhincrbyfloat tairhashkey f1 3.1 min 1.1 max 10.1]
        assert_equal -4.9 [r exhincrbyfloat tairhashkey f1 -8.0 min -5.1 max 10.1]
    }

    test {Exhincrby with params} {
        r del tairhashkey

        catch {r exhincrby tairhashkey field 2 VER -1} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby tairhashkey field 2 ABS 0} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby tairhashkey field 2 EX -2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby tairhashkey field 2 EX 2 EXAT 2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby tairhashkey field 2 PX 2 PXAT 2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby tairhashkey field 2 EX 2 PX 2} err
        assert_match {*ERR*syntax*error*} $err

        assert_equal 1 [r exhincrby tairhashkey field 1]
        assert_equal 1 [r exhver tairhashkey field ]
        catch {r exhincrby tairhashkey field 1 VER 2} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal 1 [r exhget tairhashkey field ]
        assert_equal 2 [r exhincrby tairhashkey field 1 VER 0]
        assert_equal 2 [r exhver tairhashkey field ]
        assert_equal 3 [r exhincrby tairhashkey field 1 VER 2]
        assert_equal 4 [r exhincrby tairhashkey field 1 ABS 10]
        assert_equal 10 [r exhver tairhashkey field ]
        assert_equal 5 [r exhincrby tairhashkey field 1 VER 10 EX 1]
        assert_equal 11 [r exhver tairhashkey field ]
        after 2000
        assert_equal 0 [r exhexists tairhashkey field]

        assert_equal 1 [r exhincrby tairhashkey field 1 EX 2]
        assert_equal 1 [r exhlen tairhashkey]
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }
    }

    test {Exhincrbyfloat with params} {
        r del tairhashkey

        catch {r exhincrbyfloat tairhashkey field 2 VER -1} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat tairhashkey field 2 ABS 0} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat tairhashkey field 2 EX -2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat tairhashkey field 2 EX 2 EXAT 2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat tairhashkey field 2 PX 2 PXAT 2} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat tairhashkey field 2 EX 2 PX 2} err
        assert_match {*ERR*syntax*error*} $err

        assert_equal 1 [r exhincrbyfloat tairhashkey field 1]
        assert_equal 1 [r exhver tairhashkey field ]
        catch {r exhincrbyfloat tairhashkey field 1 VER 2} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal 1 [r exhget tairhashkey field ]
        assert_equal 2 [r exhincrbyfloat tairhashkey field 1 VER 0]
        assert_equal 2 [r exhver tairhashkey field ]
        assert_equal 3 [r exhincrbyfloat tairhashkey field 1 VER 2]
        assert_equal 4 [r exhincrbyfloat tairhashkey field 1 ABS 10]
        assert_equal 10 [r exhver tairhashkey field ]
        assert_equal 5 [r exhincrbyfloat tairhashkey field 1 VER 10 EX 1]
        assert_equal 11 [r exhver tairhashkey field ]
        after 2000
        assert_equal 0 [r exhexists tairhashkey field]

        assert_equal 1 [r exhincrbyfloat tairhashkey field 1 EX 2]
        assert_equal 1 [r exhlen tairhashkey]
        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 0
        } else {
            fail "fields were not actively expired"
        }
    }

    test {EXHINCRBY against non existing database key} {
        r del exhtest
        list [r exhincrby exhtest foo 2]
    } {2}

    test {EXHINCRBY against non existing hash key} {
        set rv {}
        r exhdel smallhash tmp
        r exhdel bighash tmp
        lappend rv [r exhincrby smallhash tmp 2]
        lappend rv [r exhget smallhash tmp]
        lappend rv [r exhincrby bighash tmp 2]
        lappend rv [r exhget bighash tmp]
    } {2 2 2 2}

    test {EXHINCRBY against hash key created by exhincrby itself} {
        set rv {}
        lappend rv [r exhincrby smallhash tmp 3]
        lappend rv [r exhget smallhash tmp]
        lappend rv [r exhincrby bighash tmp 3]
        lappend rv [r exhget bighash tmp]
    } {5 5 5 5}

    test {EXHINCRBY against hash key originally set with EXHSET} {
        r exhset smallhash tmp 100
        r exhset bighash tmp 100
        list [r exhincrby smallhash tmp 2] [r exhincrby bighash tmp 2]
    } {102 102}

    test {EXHINCRBY over 32bit value} {
        r exhset smallhash tmp 17179869184
        r exhset bighash tmp 17179869184
        list [r exhincrby smallhash tmp 1] [r exhincrby bighash tmp 1]
    } {17179869185 17179869185}

    test {EXHINCRBY over 32bit value with over 32bit increment} {
        r exhset smallhash tmp 17179869184
        r exhset bighash tmp 17179869184
        list [r exhincrby smallhash tmp 17179869184] [r exhincrby bighash tmp 17179869184]
    } {34359738368 34359738368}

    test {EXHINCRBY fails against hash value with spaces (left)} {
        r exhset smallhash str " 11"
        r exhset bighash str " 11"
        catch {r exhincrby smallhash str 1} smallerr
        catch {r exhincrby smallhash str 1} bigerr
        set rv {}
        lappend rv [string match "ERR*not an integer*" $smallerr]
        lappend rv [string match "ERR*not an integer*" $bigerr]
    } {1 1}

    test {EXHINCRBY fails against hash value with spaces (right)} {
        r exhset smallhash str "11 "
        r exhset bighash str "11 "
        catch {r exhincrby smallhash str 1} smallerr
        catch {r exhincrby smallhash str 1} bigerr
        set rv {}
        lappend rv [string match "ERR*not an integer*" $smallerr]
        lappend rv [string match "ERR*not an integer*" $bigerr]
    } {1 1}

    test {EXHINCRBY can detect overflows} {
        set e {}
        r exhset hash n -9223372036854775484
        assert {[r exhincrby hash n -1] == -9223372036854775485}
        catch {r exhincrby hash n -10000} e
        set e
    } {*overflow*}

    test {EXHINCRBYFLOAT against non existing database key} {
        r del htest
        list [r exhincrbyfloat htest foo 2.5]
    } {2.5}

    test {EXHINCRBYFLOAT against non existing hash key} {
        set rv {}
        r exhdel smallhash tmp
        r exhdel bighash tmp
        lappend rv [roundFloat [r exhincrbyfloat smallhash tmp 2.5]]
        lappend rv [roundFloat [r exhget smallhash tmp]]
        lappend rv [roundFloat [r exhincrbyfloat bighash tmp 2.5]]
        lappend rv [roundFloat [r exhget bighash tmp]]
    } {2.5 2.5 2.5 2.5}

    test {EXHINCRBYFLOAT against hash key created by hincrby itself} {
        set rv {}
        lappend rv [roundFloat [r exhincrbyfloat smallhash tmp 3.5]]
        lappend rv [roundFloat [r exhget smallhash tmp]]
        lappend rv [roundFloat [r exhincrbyfloat bighash tmp 3.5]]
        lappend rv [roundFloat [r exhget bighash tmp]]
    } {6 6 6 6}

    test {EXHINCRBYFLOAT against hash key originally set with EXHSET} {
        r exhset smallhash tmp 100
        r exhset bighash tmp 100
        list [roundFloat [r exhincrbyfloat smallhash tmp 2.5]] \
            [roundFloat [r exhincrbyfloat bighash tmp 2.5]]
    } {102.5 102.5}

    test {EXHINCRBYFLOAT over 32bit value} {
        r exhset smallhash tmp 17179869184
        r exhset bighash tmp 17179869184
        list [r exhincrbyfloat smallhash tmp 1] \
            [r exhincrbyfloat bighash tmp 1]
    } {17179869185 17179869185}

    test {EXHINCRBYFLOAT over 32bit value with over 32bit increment} {
        r exhset smallhash tmp 17179869184
        r exhset bighash tmp 17179869184
        list [r exhincrbyfloat smallhash tmp 17179869184] \
            [r exhincrbyfloat bighash tmp 17179869184]
    } {34359738368 34359738368}

    test {EXHINCRBYFLOAT fails against hash value with spaces (left)} {
        r exhset smallhash str " 11"
        r exhset bighash str " 11"
        catch {r exhincrbyfloat smallhash str 1} smallerr
        catch {r exhincrbyfloat smallhash str 1} bigerr
        set rv {}
        lappend rv [string match "ERR*not*float*" $smallerr]
        lappend rv [string match "ERR*not*float*" $bigerr]
    } {1 1}

    test {EXHINCRBYFLOAT fails against hash value with spaces (right)} {
        r exhset smallhash str "11 "
        r exhset bighash str "11 "
        catch {r exhincrbyfloat smallhash str 1} smallerr
        catch {r exhincrbyfloat smallhash str 1} bigerr
        set rv {}
        lappend rv [string match "ERR*not*float*" $smallerr]
        lappend rv [string match "ERR*not*float*" $bigerr]
    } {1 1}

    test {Exhkeys / exhvals / exhgetall / exhgetallwithver basic} {
        r del tairhashkey

        array set tairhashkeyh {}
        for {set i 0} {$i < 8} {incr i} {
            set key __avoid_collisions__[randstring 0 8 alpha]
            set val __avoid_collisions__[randstring 0 8 alpha]
            if {[info exists tairhashkey($key)]} {
                incr i -1
                continue
            }
            r exhset tairhashkey $key $val
            set tairhashkey($key) $val
        }

        assert_equal [lsort [r exhkeys tairhashkey]] [lsort [array names tairhashkey *]]

        set expected_vals {}
        foreach {k v} [array get tairhashkey] {
            lappend expected_vals $v
        }
        assert_equal [lsort [r exhvals tairhashkey]] [lsort $expected_vals]
        assert_equal [lsort [r exhgetall tairhashkey]] [lsort [array get tairhashkey]]
        assert_equal [] [r exhgetall tairhashkey_noexists]
        assert_equal [] [r exhgetallwithver tairhashkey_noexists]
    }

    test {Exhkeys / exhvals / exhgetall / exhgetallwithver while expired fields exist} {
        r del tairhashkey
        assert_equal 1 [r exhset tairhashkey field1 val1 PX 100]
        assert_equal 1 [r exhset tairhashkey field2 val2 PX 200]
        assert_equal 1 [r exhset tairhashkey field3 val3]

        assert_equal [lsort [r exhvals tairhashkey]] [lsort {val1 val2 val3}]
        assert_equal [lsort [r exhkeys tairhashkey]] [lsort {field1 field2 field3}]
        assert_equal [lsort [r exhgetall tairhashkey]] [lsort {field1 val1 field2 val2 field3 val3}]
        assert_equal [lsort [r exhgetallwithver tairhashkey]] [lsort {field1 val1 1 field2 val2 1 field3 val3 1}]

        after 300

        assert_equal [lsort [r exhvals tairhashkey]] [lsort {val3}]
        assert_equal [lsort [r exhkeys tairhashkey]] [lsort {field3}]
        assert_equal [lsort [r exhgetall tairhashkey]] [lsort {field3 val3}]
        assert_equal [lsort [r exhgetallwithver tairhashkey]] [lsort {field3 val3 1}]
    }

    test {Exhmget} {
        r del tairhashkey
        assert_equal 1 [r exhset tairhashkey field1 val1]
        assert_equal 1 [r exhset tairhashkey field2 val2]
        set result [r exhmget tairhashkey field1 field2 field-not-exist]
        assert_equal $result {val1 val2 {}}
    }

    test {Exhmget with expire} {
        r del tairhashkey
        r flushall
        assert_equal 1 [r exhset tairhashkey field1 val1 PX 100]
        assert_equal 1 [r exhset tairhashkey field2 val2 PX 100]
        assert_equal 1 [r exhset tairhashkey field3 val3 PX 100]
        set result [r exhmget tairhashkey field1 field2 field3]
        assert_equal $result {val1 val2 val3}

        after 200
        set result [r exhmget tairhashkey field1 field2 field3]
        assert_equal $result {{} {} {}}

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val
    }

    test {Exhsetnx} {
        r del tairhashkey

        assert_equal 1 [r exhsetnx tairhashkey field1 val1]
        assert_equal 1 [r exhsetnx tairhashkey field2 val2]
        assert_equal 0 [r exhsetnx tairhashkey field2 val2] "err while hsetnx"
    }

    test {Exhmset} {
        r del tairhashkey

        catch {r exhmset tairhashkey field1 val1 field2} err
        assert_match {*ERR*wrong*number*of*arguments*} $err

        set ret_val [r exists tairhashkey]
        assert_equal 0 $ret_val

        assert_equal OK [r exhmset tairhashkey field1 val1 field2 val2]
        set result [r exhmget tairhashkey field1 field2 field-not-exist]
        assert_equal $result {val1 val2 {}}
    }

    test {Exhver} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val]
        assert_equal 1 [r exhver tairhashkey field]

        assert_equal 0 [r exhset tairhashkey field val]
        assert_equal 2 [r exhver tairhashkey field]

        assert_equal -1 [r exhver tairhashkey-not-exist field1]
        assert_equal -2 [r exhver tairhashkey field-not-exist]
    }

    test {Exhttl} {
        r del tairhashkey

        set ttl 100
        assert_equal 1 [r exhset tairhashkey field1 val1 EX $ttl]
        assert_equal $ttl [r exhttl tairhashkey field1]

        assert_equal 1 [r exhset tairhashkey field2 val2]
        assert_equal -1 [r exhttl tairhashkey field2]

        assert_equal -2 [r exhttl tairhashkey-not-exist field1]
        assert_equal -3 [r exhttl tairhashkey field-not-exist]
    }

    test {Exhver} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val]
        assert_equal 1 [r exhver tairhashkey field]

        assert_equal 1 [r exhsetver tairhashkey field 10]
        assert_equal 10 [r exhver tairhashkey field]

        assert_equal 0 [r exhset tairhashkey field val]
        assert_equal 11 [r exhver tairhashkey field]

        assert_equal 0 [r exhsetver tairhashkey-not-exist field1 10]
        assert_equal 0 [r exhsetver tairhashkey field-not-exist 10]

        assert_equal -1 [r exhver tairhashkey-not-exist field1]
        assert_equal -2 [r exhver tairhashkey field-not-exist]

        catch {r exhsetver tairhashkey field -1} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhsetver tairhashkey field 0} err
        assert_match {*ERR*syntax*error*} $err
    }

    test {Exhver when expire} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val PX 100]
        assert_equal 1 [r exhver tairhashkey field]

        wait_for_condition 100 50 {
            [r exists tairhashkey] == 0
        } else {
            fail "tairhashkey was not actively expired"
        }

        assert_equal -1 [r exhver tairhashkey field]

        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val EX 2]
        assert_equal 1 [r exhver tairhashkey field]

        assert_equal 1 [r exhsetver tairhashkey field 10]
        assert_equal 10 [r exhver tairhashkey field]

        after 3000

        assert_equal 0 [r exhsetver tairhashkey field 10]
        assert_equal -1 [r exhver tairhashkey field]
    }

    test {Exhexpire/exhexpireat} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val]
        assert_equal -1 [r exhttl tairhashkey field]

        assert_equal 1 [r exhexpire tairhashkey field 100]
        assert_equal 100 [r exhttl tairhashkey field]
        assert_equal 1 [r exhexists tairhashkey field]

        assert_equal 1 [r exhexpireat tairhashkey field 100]
        assert_equal 0 [r exhexists tairhashkey field]
    }

    test {Exhexpire/exhexpireat with params} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field val]
        assert_equal 1 [r exhver tairhashkey field ]
        catch {r exhexpire tairhashkey field 100 VER 2} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal -1 [r exhttl tairhashkey field]
        assert_equal 1 [r exhexpire tairhashkey field 100 VER 1]
        assert_equal 100 [r exhttl tairhashkey field]
        assert_equal 2 [r exhver tairhashkey field ]
        assert_equal 1 [r exhexpire tairhashkey field 200 VER 0]
        assert_equal 200 [r exhttl tairhashkey field]
    }

    # test {SwapDB with active expire} {
    #     r flushall
    #     r select 10
    #     create_big_tairhash_with_expire exk1 10 2
    #     create_big_tairhash_with_expire exk2 10 2
    #     create_big_tairhash_with_expire exk3 10 2

    #     assert_equal 3 [r dbsize]
    #     r swapdb 10 11
    #     assert_equal 0 [r dbsize]
    #     r select 11
    #     assert_equal 3 [r dbsize]
    #     after 3000
    #     assert_equal 0 [r dbsize]   

    #     set info [r exhexpireinfo]
    #     assert { [string match "*db: 11, active_expired_fields: 30*" $info] }

    #     r select 10
    #     create_big_tairhash_with_expire exk1 20 2
    #     create_big_tairhash_with_expire exk2 20 2
    #     create_big_tairhash_with_expire exk3 20 2

    #     r swapdb 10 11
    #     r swapdb 11 12
    #     r swapdb 12 10

    #     after 3000
    #     assert_equal 0 [r dbsize]   
    #     set info [r exhexpireinfo]
    #     assert { [string match "*db: 10, active_expired_fields: 60*db: 12, active_expired_fields: 30*" $info] }
    # }

    # If you are run in SORT_MODE mode ,you can uncomment the following lines
    # test {Copy with active expire} {
    #     r del tairhashkey
    #     r del tairhashkey_new
    #     assert_equal 1 [r exhset tairhashkey field1 val1 ex 2]
    #     assert_equal 1 [r exhset tairhashkey field2 val2 ex 1]

    #     assert_equal 1 [r copy tairhashkey tairhashkey_new]

    #     set slave_ttl [r exhttl tairhashkey_new field1]
    #     assert {$slave_ttl <= 2 && $slave_ttl > 0 }

    #     set slave_ttl [r exhttl tairhashkey_new field2]
    #     assert {$slave_ttl <= 1 && $slave_ttl > 0 }

    #     after 3000

    #     assert_equal 0 [r exists tairhashkey_new]
    # }

    test {Reload after Exhset } {
        r del tairhashkey
        set val exhsetfieldvalue
        assert_equal 1 [r exhset tairhashkey field $val]
        r debug reload
        assert_equal 1 [r exhexists tairhashkey field]
        assert_equal $val [r exhget tairhashkey field]
        assert_equal -1 [r exhttl tairhashkey field]
        assert_equal -1 [r exhttl tairhashkey field]
    }

    test {Reload after tairhash field expire } {
        r del tairhashkey
        set val exhsetfieldvalue
        assert_equal 1 [r exhset tairhashkey field $val EXAT 5]
        r debug reload
        assert_equal 0 [r exhexists tairhashkey field]
    }

    test {tairhash aof} {
        r del tairhashkey
        set new_field [r exhset tairhashkey field val EX 50]
        assert_equal 1 $new_field

        set new_field [r exhset tairhashkey field val EX 3]
        assert_equal 0 $new_field

        set new_field [r exhset tairhashkey field2 val2]
        assert_equal 1 $new_field

        set ret_ver [r exhver tairhashkey field]
        assert_equal 2 $ret_ver

        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof

        set ret_val [r exhget tairhashkey field]
        assert_equal val $ret_val

        set ret_ver [r exhver tairhashkey field]
        assert_equal 2 $ret_ver

        after 4000

        set ret_ver [r exhver tairhashkey field]
        assert_equal -2 $ret_ver

        set ret_ver [r exhver tairhashkey field2]
        assert_equal 1 $ret_ver
    }

    test {tairhash type} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set res [r type tairhashkey]
        assert_equal $res "tairhash-"
    }

    test {tairhash memusage} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field1 val1]

        set usage1 [r memory usage tairhashkey]

        assert_equal 1 [r exhset tairhashkey field2 val2]

        set usage2 [r memory usage tairhashkey]

        assert_equal 1 [r exhset tairhashkey field3 val3]

        set usage3 [r memory usage tairhashkey]

        assert {$usage2 > $usage1}
        assert {$usage3 > $usage2}
    }

    test {tairhash get when last field expired} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val PX 500]
        assert_equal 1 $new_field

        set ret [r exhget tairhashkey field]
        assert_equal val $ret

        after 1000

        set ret [r exhget tairhashkey field]
        assert_equal "" $ret

        # set ret [r exhdel tairhashkey field]
        # assert_equal 0 $ret

        set ret [r exhlen tairhashkey]
        assert_equal 0 $ret

        set res [r exists tairhashkey]
        assert_equal 0 $res "assert fail, tairhash still exist"
    }

    test {tairhash active expired} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val EX 1]
        assert_equal 1 $new_field

        set ret [r exhget tairhashkey field]
        assert_equal val $ret

        wait_for_condition 100 50 {
            [r exists tairhashkey] == 0
        } else {
            fail "tairhash still exists"
        }
    }

    test {Exhpersist} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field1 val1 EX 1]
        assert_equal 1 [r exhset tairhashkey field2 val2 EX 1]
        
        assert_equal 1 [r exhpersist tairhashkey field1]

        after 3000

        assert_equal 1 [r exhexists tairhashkey field1]
        assert_equal 0 [r exhexists tairhashkey field2]

        assert_equal 0 [r exhpersist tairhashkey field2]
    }

    test {Exhgetwithver} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set ret [r exhgetwithver tairhashkey field]
        assert_equal "val 1" $ret
    }

    test {Exhmgetwithver} {
        r del tairhashkey

        assert_equal 1 [r exhset tairhashkey field1 val1]
        assert_equal 1 [r exhset tairhashkey field2 val2]

        set result [r exhmgetwithver tairhashkey field1 field2 field-not-exist]
        assert_equal $result {{val1 1} {val2 1} {}}

        set result [r exhmgetwithver tairhashkey-not-exist field1 field2 field-not-exist]
        assert_equal $result {{} {} {}}
    }

    test {Exhmsetwithopts} {
        r del tairhashkey

        assert_equal OK [r exhmsetwithopts tairhashkey field1 val1 4 10 field2 val2 4 10]
        catch {r exhmsetwithopts tairhashkey field1 val1 4 10 field2 val2 4 10} err
        assert_match {*ERR*update*version*is*stale} $err
        assert_equal OK [r exhmsetwithopts tairhashkey field1 val1 1 1000 field2 val2 1 3]

        after 1000
        assert_equal "val1 2" [r exhgetwithver tairhashkey field1]
        assert_equal "val2 2" [r exhgetwithver tairhashkey field2]

        after 2200
        assert_equal "val1 2" [r exhgetwithver tairhashkey field1]
        assert_equal "" [r exhgetwithver tairhashkey field2]
    }

    test {Exhmsetwithopts active expire} {
        r del tairhashkey

        assert_equal OK [r exhmsetwithopts tairhashkey field1 val1 4 10 field2 val2 4 10]
        assert_equal OK [r exhmsetwithopts tairhashkey field1 val1 1 1000 field2 val2 1 2]

        after 1000
        assert_equal "val1 2" [r exhgetwithver tairhashkey field1]
        assert_equal "val2 2" [r exhgetwithver tairhashkey field2]

        wait_for_condition 100 50 {
            [r exhlen tairhashkey] == 1
        } else {
            fail "field was not actively expired"
        }
    }

    test {tairhash set ignore version} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set ret [r exhgetwithver tairhashkey field]
        assert_equal "val 1" $ret

        catch {r exhset tairhashkey field val1 VER 10} err
        assert_match {*ERR*update*version*is*stale} $err

        set new_field [r exhset tairhashkey field val1 VER 0]
        assert_equal 0 $new_field

        set ret [r exhgetwithver tairhashkey field]
        assert_equal "val1 2" $ret
    }

    test {tairhash dump/restore} {
        r del tairhashkey

        set new_field [r exhset tairhashkey field val]
        assert_equal 1 $new_field

        set dump [r dump tairhashkey]
        r del tairhashkey

        assert_equal "OK" [r restore tairhashkey 0 $dump]

        set ret [r exhgetwithver tairhashkey field]
        assert_equal "val 1" $ret
    }

    test "EXHSCAN" {
        # Create the Hash
        r del tairhashkey
        set count 1000
        set elements {}
        for {set j 0} {$j < $count} {incr j} {
            lappend elements key:$j $j
        }
        r exhmset tairhashkey {*}$elements


        # Test HSCAN
        set cur 0
        set keys {}
        while 1 {
            set res [r exhscan tairhashkey $cur]
            set cur [lindex $res 0]
            set k [lindex $res 1]
            lappend keys {*}$k
            if {$cur == 0} break
        }

        set keys2 {}
        foreach {k v} $keys {
            assert {$k eq "key:$v"}
            lappend keys2 $k
        }

        set keys2 [lsort -unique $keys2]
        assert_equal $count [llength $keys2]
    }

    test "EXHSCAN with PATTERN" {
        r del tairhashkey
        r exhmset tairhashkey foo 1 fab 2 fiz 3 foobar 10 1 a 2 b 3 c 4 d
        set res [r exhscan tairhashkey 0 MATCH foo* COUNT 10000]
        lsort -unique [lindex $res 1]
    } {1 10 foo foobar}

     test {Exhset keepttl} {
        r del exhashkey

        catch {r exhset exhashkey field val ex 3 keepttl} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset exhashkey field val keepttl ex 3} err
        assert_match {*ERR*syntax*error*} $err

        r del exhashkey

        assert_equal 1 [r exhset exhashkey field val ex 3]
        assert_equal 0 [r exhset exhashkey field val]
        assert_equal -1 [r exhttl exhashkey field]

        r del exhashkey
        
        assert_equal 1 [r exhset exhashkey field val ex 3]
        assert_equal 0 [r exhset exhashkey field val keepttl]
        set ttl [r exhttl exhashkey field]
        assert {$ttl > 1}
    }

    test {Exhincrby keepttl} {
        r del exhashkey

        catch {r exhincrby exhashkey field 1 ex 3 keepttl} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrby exhashkey field 1 keepttl ex 3} err
        assert_match {*ERR*syntax*error*} $err

        r del exhashkey

        assert_equal 1 [r exhincrby exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrby exhashkey field 1]
        assert_equal -1 [r exhttl exhashkey field]

        r del exhashkey
        
        assert_equal 1 [r exhincrby exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrby exhashkey field 1 keepttl]
        set ttl [r exhttl exhashkey field]
        assert {$ttl > 1}
    }

    test {Exhincrbyfloat keepttl} {
        r del exhashkey

        catch {r exhincrbyfloat exhashkey field 1 ex 3 keepttl} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhincrbyfloat exhashkey field 1 keepttl ex 3} err
        assert_match {*ERR*syntax*error*} $err

        r del exhashkey

        assert_equal 1 [r exhincrbyfloat exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrbyfloat exhashkey field 1]
        assert_equal -1 [r exhttl exhashkey field]

        r del exhashkey
        
        assert_equal 1 [r exhincrbyfloat exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrbyfloat exhashkey field 1 keepttl]
        set ttl [r exhttl exhashkey field]
        assert {$ttl > 1}
    }

    test {Exhash with expire 0} {
        r del exhashkey

        assert_equal 1 [r exhset exhashkey field val ex 3]
        assert_equal 1 [r exhexpire exhashkey field 0]
        assert_equal -3 [r exhttl exhashkey field]
        assert_equal 0 [r exists exhashkey]

        assert_equal 1 [r exhincrby exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrby exhashkey field 1 ex 0]
        assert_equal -3 [r exhttl exhashkey field]
        assert_equal 0 [r exists exhashkey]

        assert_equal 1 [r exhincrbyfloat exhashkey field 1 ex 3]
        assert_equal 2 [r exhincrbyfloat exhashkey field 1 ex 0]
        assert_equal -3 [r exhttl exhashkey field]
        assert_equal 0 [r exists exhashkey]

        assert_equal 1 [r exhset exhashkey field 1 ex 3]
        assert_equal 0 [r exhset exhashkey field 1 ex 0]
        assert_equal -3 [r exhttl exhashkey field]
        assert_equal 0 [r exists exhashkey]
    }

    test {Exhash field expired event notify} {
       r select 0
       r del exhashkey
       r select 1
       r del exhashkey2
       
       set rd1 [tairhash_deferring_client]
       set rd2 [tairhash_deferring_client]

       assert_equal {1} [psubscribe $rd1 {tairhash*}]
       assert_equal {1} [psubscribe $rd2 {tairhash@1@exhashkey2*}]

       r select 0
       assert_equal 1 [r exhset exhashkey foo bar ex 1]

       r select 1
       assert_equal 1 [r exhset exhashkey2 foo bar ex 1]
       
       after 2000
       assert_equal {pmessage tairhash* tairhash@0@exhashkey__:expired foo} [$rd1 read]
       assert_equal {pmessage tairhash* tairhash@1@exhashkey2__:expired foo} [$rd1 read]
       assert_equal {pmessage tairhash@1@exhashkey2* tairhash@1@exhashkey2__:expired foo} [$rd2 read]
       $rd1 close
       $rd2 close
    }

    test {Exhash GT version} {
        r del exhashkey

        catch {r exhset tairhashkey field 1 abs 10 gt 11} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field 1 ver 0 gt 11} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field 1 ver 0 abs 11} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field 1 abs 0} err
        assert_match {*ERR*syntax*error*} $err

        catch {r exhset tairhashkey field 1 gt 0} err
        assert_match {*ERR*syntax*error*} $err

        assert_equal 1 [r exhset tairhashkey field 1 abs 10]

        catch {r exhset tairhashkey field 2 gt 9} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal 0 [r exhset tairhashkey field 2 gt 13]
        assert_equal 13 [r exhver  tairhashkey field]

        catch {r exhincrby tairhashkey field 2 gt 13} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal 4 [r exhincrby tairhashkey field 2 gt 14]
        assert_equal 14 [r exhver  tairhashkey field]

        catch {r exhexpire tairhashkey field 1 gt 14} err
        assert_match {*ERR*update*version*is*stale*} $err
        assert_equal 1 [r exhexpire tairhashkey field 1 gt 20]
        assert_equal 20 [r exhver tairhashkey field]

        after 1000

        assert_equal {} [r exhget tairhashkey field]
        assert_equal -1 [r exhver tairhashkey field]
    }
    
    start_server {tags {"tairhash repl"} overrides {bind 0.0.0.0}} {
        r module load $testmodule
        set slave [srv 0 client]
        set slave_host [srv 0 host]
        set slave_port [srv 0 port]
        set slave_log [srv 0 stdout]

        start_server { overrides {bind 0.0.0.0}} {
            r module load $testmodule
            set master [srv 0 client]
            set master_host [srv 0 host]
            set master_port [srv 0 port]

            $slave slaveof $master_host $master_port

            wait_for_condition 50 100 {
                [lindex [$slave role] 0] eq {slave} &&
                [string match {*master_link_status:up*} [$slave info replication]]
            } else {
                fail "Can't turn the instance into a replica"
            }

            test {Exhset/exhget master-slave} {
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field val EX 2]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field]
                assert_equal val $ret_val

                $master WAIT 1 5000

                set ret_val [$slave exhget tairhashkey field]
                assert_equal val $ret_val

                after 4000

                set ret_val [$slave exhget tairhashkey field]
                assert_equal "" $ret_val

                set ret_val [$master exhget tairhashkey field]
                assert_equal "" $ret_val
            }

            test {Exhexpire/exhexpireat master-slave} {
                $master del tairhashkey

                assert_equal 1 [$master exhset tairhashkey field val]
                $master WAIT 1 5000
                assert_equal -1 [$slave exhttl tairhashkey field]

                assert_equal 1 [$master exhexpire tairhashkey field 100]

                $master WAIT 1 5000

                set slave_ttl [$slave exhttl tairhashkey field]
                assert {$slave_ttl <= 100 && $slave_ttl >=90 }
                assert_equal 1 [$slave exhexists tairhashkey field]
            }

            test {Exhsetver master-slave} {
                $master del tairhashkey

                assert_equal 1 [$master exhset tairhashkey field val]
                $master WAIT 1 5000
                assert_equal 1 [$slave exhver tairhashkey field]

                assert_equal 1 [$master exhsetver tairhashkey field 10]
                $master WAIT 1 5000
                assert_equal 10 [$slave exhver tairhashkey field]
            }

            test {Exhgetall / exhgetallwithver  master-slave} {
                $master del tairhashkey

                assert_equal 1 [$master exhset tairhashkey field1 val1 PX 100]
                assert_equal 1 [$master exhset tairhashkey field2 val2 PX 200]
                assert_equal 1 [$master exhset tairhashkey field3 val3]

                $master WAIT 1 5000

                assert_equal [lsort [$slave exhvals tairhashkey]] [lsort {val1 val2 val3}]
                assert_equal [lsort [$slave exhkeys tairhashkey]] [lsort {field1 field2 field3}]
                assert_equal [lsort [$slave exhgetall tairhashkey]] [lsort {field1 val1 field2 val2 field3 val3}]
                assert_equal [lsort [$slave exhgetallwithver tairhashkey]] [lsort {field1 val1 1 field2 val2 1 field3 val3 1}]

                after 500

                assert_equal [lsort [$slave exhvals tairhashkey]] [lsort {val3}]
                assert_equal [lsort [$slave exhkeys tairhashkey]] [lsort {field3}]
                assert_equal [lsort [$slave exhgetall tairhashkey]] [lsort {field3 val3}]
                assert_equal [lsort [$slave exhgetallwithver tairhashkey]] [lsort {field3 val3 1}]
            }

            test {Active expire master-slave} {
                $master select 0
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field1 val EX 1]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field1]
                assert_equal val $ret_val

                set new_field [$master exhset tairhashkey field2 val EX 3]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field2]
                assert_equal val $ret_val

                $master select 9
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field1 val EX 1]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field1]
                assert_equal val $ret_val

                set new_field [$master exhset tairhashkey field2 val EX 3]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field2]
                assert_equal val $ret_val

                $master select 15
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field1 val EX 1]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field1]
                assert_equal val $ret_val

                set new_field [$master exhset tairhashkey field2 val EX 3]
                assert_equal 1 $new_field

                set ret_val [$master exhget tairhashkey field2]
                assert_equal val $ret_val

                $master WAIT 1 5000

                after 2000
                $slave select 0

                set h_len [$slave exhlen tairhashkey]
                assert {$h_len <= 1 && $h_len >=0 }

                set ret_val [$slave exhget tairhashkey field1]
                assert_equal "" $ret_val

                $slave select 9
                set h_len [$slave exhlen tairhashkey]
                assert {$h_len <= 1 && $h_len >=0 }

                set ret_val [$slave exhget tairhashkey field1]
                assert_equal "" $ret_val

                $slave select 15
                set h_len [$slave exhlen tairhashkey]
                assert {$h_len <= 1 && $h_len >=0 }

                set ret_val [$slave exhget tairhashkey field1]
                assert_equal "" $ret_val

                $slave select 0
                wait_for_condition 100 50 {
                    [$slave exhlen tairhashkey] == 0
                } else {
                    fail "fields were not actively expired on the replica"
                }

                set ret_val [$slave exhget tairhashkey field2]
                assert_equal "" $ret_val

                set ret_val [r exists tairhashkey]
                assert_equal 0 $ret_val

                $slave select 9
                wait_for_condition 100 50 {
                    [$slave exhlen tairhashkey] == 0
                } else {
                    fail "fields were not actively expired"
                }

                set ret_val [$slave exhget tairhashkey field2]
                assert_equal "" $ret_val

                set ret_val [r exists tairhashkey]
                assert_equal 0 $ret_val

                $slave select 15
                wait_for_condition 100 50 {
                    [$slave exhlen tairhashkey] == 0
                } else {
                    fail "fields were not actively expired"
                }

                set ret_val [$slave exhget tairhashkey field2]
                assert_equal "" $ret_val

                set ret_val [r exists tairhashkey]
                assert_equal 0 $ret_val
            }

            test {Exhincrby master-slave} {
                $master del tairhashkey

                set incr_val 9
                set new_cnt [$master exhincrby tairhashkey field $incr_val]
                assert_equal $incr_val $new_cnt

                $master WAIT 1 5000

                set val [$slave exhget tairhashkey field]
                assert_equal $incr_val $val
            }

            test {Exhincrbyfloat master-slave} {
                $master del tairhashkey

                set float_incr_val 0.9
                set new_cnt [$master exhincrbyfloat tairhashkey field $float_incr_val]
                assert_equal $float_incr_val $new_cnt

                $master WAIT 1 5000

                set val [$slave exhget tairhashkey field]
                assert_equal $float_incr_val $val
            }

            test {Exhgetwithver master-slave} {
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field val EX 2]
                assert_equal 1 $new_field

                set ret [$master exhgetwithver tairhashkey field]
                assert_equal "val 1" $ret

                $master WAIT 1 5000

                set ret [$slave exhgetwithver tairhashkey field]
                assert_equal "val 1" $ret

                after 3000

                set ret [$slave exhgetwithver tairhashkey field]
                assert_equal "" $ret
            }

            test {Exhdel} {
                $master del tairhashkey

                set new_field [$master exhset tairhashkey field1 val1]
                assert_equal 1 $new_field

                set new_field [$master exhset tairhashkey field2 val2]
                assert_equal 1 $new_field

                $master WAIT 1 5000

                set ret_val [$slave exhget tairhashkey field1]
                assert_equal val1 $ret_val

                set ret_val [$slave exhget tairhashkey field2]
                assert_equal val2 $ret_val

                set del_num [$master exhdel tairhashkey field1]
                assert_equal 1 $del_num

                $master WAIT 1 5000

                set ret_val [$slave exhget tairhashkey field1]
                assert_equal "" $ret_val

                set del_num [$master exhdel tairhashkey field1 field2 field3]
                assert_equal 1 $del_num

                $master WAIT 1 5000

                set ret_val [$slave exhget tairhashkey field2]
                assert_equal "" $ret_val

                set exist_num [$slave exists tairhashkey]
                assert_equal 0 $exist_num
            }

            test {Exhexists} {
                $master del tairhashkey

                set exist_num [$master exhexists tairhashkey field]
                assert_equal 0 $exist_num

                set exist_num [$slave exhexists tairhashkey field]
                assert_equal 0 $exist_num

                set new_field [$master exhset tairhashkey field1 val]
                assert_equal 1 $new_field

                set exist_num [$master exhexists tairhashkey field1]
                assert_equal 1 $exist_num

                $master WAIT 1 5000

                set exist_num [$slave exhexists tairhashkey field1]
                assert_equal 1 $exist_num

                set new_field [r exhset tairhashkey field2 val EX 2]
                assert_equal 1 $new_field

                $master WAIT 1 5000

                set exist_num [$slave exhexists tairhashkey field2]
                assert_equal 1 $exist_num

                after 3000

                set exist_num [$slave exhexists tairhashkey field2]
                assert_equal 0 $exist_num
            }

            test {A replica gets the expire a field has after an increment, KEEPTTL or EXHPERSIST} {
                write_kept_expires $master tairhashkey
                assert_equal 1 [$master WAIT 1 5000]
                assert_kept_expires $slave tairhashkey
                $master del tairhashkey
            }

            # test {SwapDB with active expire in replica} {
            #     $master flushall
            #     $master select 10
            #     $master exhset exk1 f v ex 2
            #     $master exhset exk2 f v ex 2
            #     $master exhset exk3 f v ex 2

            #     assert_equal 3 [$master dbsize]
            #     $master swapdb 10 11
            #     assert_equal 0 [$master dbsize]
            #     $master select 11
            #     assert_equal 3 [$master dbsize]

            #     $master WAIT 1 5000

            #     $slave select 11
            #     assert_equal 3 [$slave dbsize]

            #     after 3000
            #     assert_equal 0 [$master dbsize]   
            #     assert_equal 0 [$slave dbsize]  
            # }
        }
    }
}

start_server {tags {"slab_bug_reproduce"}} {
    test "Test Slab consistency after extensive delete" {
        r module load $testmodule
        
        set key "test_slab_key"
        # 1. Fill multiple slabs (Slab size is 512)
        # Insert 1500 items. Should create ~3-4 slabs.
        for {set i 0} {$i < 1500} {incr i} {
            r exhset $key field_$i val ex $i
        }
        
        # 2. Delete items from the beginning (Smallest expires/keys)
        # This forces the First Slab's Min Value to increase repeatedly.
        # This is where the potential order invariant violation happens.
        for {set i 0} {$i < 1000} {incr i} {
            r exhdel $key field_$i
        }
        
        # 3. Verify the remaining items are accessible.
        # If the First Slab's Min increased but 'leapfrogged' the Second Slab,
        # the Second Slab might become unreachable or data could be corrupted.
        for {set i 1000} {$i < 1500} {incr i} {
            assert_equal [r exhget $key field_$i] "val"
        }
        
        assert_equal [r exhlen $key] 500
    }

    test "Test Slab Split and Merge random operations" {
        r del $key
        # Random operations to trigger split/merge and potential race/logic errors
        for {set i 0} {$i < 2000} {incr i} {
            set action [expr {int(rand()*10)}]
            set f_id [expr {int(rand()*1000)}]
            set expire [expr {int(rand()*100000)}]
            
            if {$action < 7} {
                # 70% Set
                r exhset $key f_$f_id val ex $expire
            } else {
                # 30% Del
                r exhdel $key f_$f_id
            }
        }
        # Just ensure it didn't crash
        r ping
    }

    test "Test Slab churn with updates and deletes" {
        set key "test_slab_churn"
        r del $key

        # insert enough items to span multiple slabs
        for {set i 0} {$i < 1200} {incr i} {
            r exhset $key field_$i val ex 10
        }

        # update half of them to a later expire, delete some
        for {set i 0} {$i < 600} {incr i} {
            r exhset $key field_$i val ex 20
        }
        for {set i 600} {$i < 900} {incr i} {
            r exhdel $key field_$i
        }

        assert_equal 900 [r exhlen $key]

        # verify remaining fields exist
        for {set i 0} {$i < 600} {incr i} {
            assert_equal "val" [r exhget $key field_$i]
        }
        for {set i 900} {$i < 1200} {incr i} {
            assert_equal "val" [r exhget $key field_$i]
        }
    }

    test "Test Slab delete non-existing fields" {
        set key "test_slab_del_missing"
        r del $key
        for {set i 0} {$i < 300} {incr i} {
            r exhset $key field_$i val ex 5
        }

        # delete existing and non-existing fields mixed
        for {set i 0} {$i < 600} {incr i} {
            r exhdel $key field_$i
        }

        assert_equal 0 [r exhlen $key]
        assert_equal 0 [r exists $key]
    }

    test "Test Slab expire boundary and fast TTL" {
        set key "test_slab_fast_ttl"
        r del $key

        # very small ttl
        r exhset $key field1 val PX 1
        r exhset $key field2 val PX 2
        r exhset $key field3 val EX 1

        wait_for_condition 100 50 {
            [r exhlen $key] == 0
        } else {
            fail "fields were not actively expired"
        }
        assert_equal "" [r exhget $key field1]
        assert_equal "" [r exhget $key field2]
        assert_equal "" [r exhget $key field3]
    }

    test "Test Slab same field repeated set/del" {
        set key "test_slab_repeat"
        r del $key

        for {set i 0} {$i < 500} {incr i} {
            r exhset $key field val ex [expr {($i % 3) + 1}]
            if {$i % 2 == 0} {
                r exhdel $key field
            }
        }

        # final set to ensure field exists
        r exhset $key field val ex 2
        assert_equal 1 [r exhexists $key field]
    }

    test "Test Slab scan during expirations" {
        set key "test_slab_scan"
        r del $key

        for {set i 0} {$i < 800} {incr i} {
            r exhset $key field_$i val ex 1
        }

        after 1500

        # scan should not crash even if most fields expired
        set cur 0
        while 1 {
            set res [r exhscan $key $cur]
            set cur [lindex $res 0]
            if {$cur == 0} break
        }

        assert_equal 0 [r exhlen $key]
    }

    test "Active expire removes exactly the expired fields of a partially expired key" {
        # A random mix of TTLs gives the groups of four lanes every combination of on-time and
        # timed-out fields, and sizes that are not a multiple of 8 also run the scalar tail.
        expr {srand(20261111)}
        foreach size {61 67 200} {
            set key "test_partial_active_expire_$size"
            r del $key
            set keep {}
            for {set i 0} {$i < $size} {incr i} {
                if {rand() < 0.5} {
                    r exhset $key field_$i val PX 500
                } else {
                    r exhset $key field_$i val EX 100
                    lappend keep field_$i
                }
            }

            # EXHLEN neither triggers nor filters expiration, so only active expire can shrink it.
            set want [llength $keep]
            wait_for_condition 100 100 {
                [r exhlen $key] == $want
            } else {
                fail "active expire left [r exhlen $key] of $size fields, expected $want"
            }
            assert_equal [lsort $keep] [lsort [r exhkeys $key]]
            r del $key
        }
    }
}

start_server {tags {"tairhash active-expire-budget"}} {
    # A small per-loop budget makes one active expire cycle stop partway through its keys.
    r module load $testmodule active_expire_keys_per_loop 10

    test {Active expire leaves keys after the spent budget intact} {
        # Each key expires part of its fields, so the first key ends the cycle on a partially
        # expired slab and spends the budget; the cycle must not touch the keys after it.
        for {set k 0} {$k < 8} {incr k} {
            r del budget$k
            for {set i 0} {$i < 10} {incr i} {
                r exhset budget$k short$i v PX 150
            }
            r exhset budget$k keep1 v EX 1000
            r exhset budget$k keep2 v EX 1000
        }

        # EXHLEN neither triggers nor filters expiration, so only active expire can bring it to 2.
        for {set k 0} {$k < 8} {incr k} {
            wait_for_condition 100 100 {
                [r exhlen budget$k] == 2
            } else {
                fail "budget$k has [r exhlen budget$k] fields, expected 2"
            }
        }
        for {set k 0} {$k < 8} {incr k} {
            assert_equal v [r exhget budget$k keep1]
            assert_equal 1 [r exhdel budget$k keep1]
            assert {[r exhttl budget$k keep2] > 900}
            assert_equal 1 [r exhdel budget$k keep2]
            assert_equal 0 [r exists budget$k]
        }
        assert_equal PONG [r ping]
    }
}

start_server {tags {"tairhash passive-expire"}} {
    # Without active expire only passive expiry and lazy reads remove fields, and the server's
    # own key expiry runs only when a key is accessed.
    r module load $testmodule enable_active_expire 0
    r debug set-active-expire 0

    test {Passive expire skips a key that its own TTL removed} {
        r select 12
        r del k1 other
        r exhset k1 f v PX 100
        r pexpire k1 100
        after 300
        assert_equal 1 [r exhset other f v]
        assert_equal 0 [r exists k1]
        r del other
    }

    test {Expire index entries of a key dropped while loading are skipped} {
        r select 12
        r flushdb
        r exhset k2 f v PX 200
        r pexpire k2 50
        after 100
        # k2 is saved with an expired key TTL and dropped while loading, after its field was indexed.
        r debug reload
        assert_equal 0 [r exists k2]
        r set k2 str
        after 300
        assert_equal 1 [r exhset other f v]
        assert_equal str [r get k2]
        r del k2 other
    }

    # The DUMP payload of a TairHash with one field whose version and expire are the given 64-bit
    # values, as 16 hex digits each. Commands cannot store every value a payload can carry.
    proc tairhash_payload {version expire} {
        # Values this large are saved as 0x81 and their 8 bytes, which are replaced in the dump.
        set version_mark 1234567890abcdf1
        set expire_mark 1234567890abcdf0
        r del payloadsrc
        r exhset payloadsrc f v PXAT [expr 0x$expire_mark] ABS [expr 0x$version_mark]
        set body [string range [r dump payloadsrc] 0 end-8]
        r del payloadsrc
        foreach {mark value} [list $version_mark $version $expire_mark $expire] {
            set at [string first [binary format H* 81$mark] $body]
            set body [string replace $body [expr {$at + 1}] [expr {$at + 8}] [binary format H* $value]]
        }
        # The payload ends with the CRC64 of everything before it.
        set crc 0
        binary scan $body cu* bytes
        foreach byte $bytes {
            set crc [expr {$crc ^ $byte}]
            for {set bit 0} {$bit < 8} {incr bit} {
                set crc [expr {($crc >> 1) ^ (($crc & 1) ? 0x95AC9329AC4BC9B5 : 0)}]
            }
        }
        return $body[binary format w $crc]
    }

    start_server {overrides {appendonly yes aof-use-rdb-preamble no}} {
        r module load $testmodule

        test {EXHPERSIST replays versions that EXHSET ABS cannot set} {
            foreach {stored version} {0000000000000000 0 8000000000000000 -9223372036854775808} {
                r restore rk 0 [tairhash_payload $stored 7fffffffffffffff]
                assert_equal 1 [r exhpersist rk f]
                r debug loadaof
                assert_equal [list v $version] [r exhgetwithver rk f]
                assert_equal -1 [r exhpttl rk f]
                r del rk
            }
        }

        test {A stored expire of -1 does not stand for a hash without expiring fields} {
            r del plain rk probe
            r exhset plain f v
            # rk has a field with a stored expire of -1, which loads as an expired field. Renaming
            # over rk must take its expire index entry with it, or active expire finds that entry
            # naming a hash that has no index at all.
            set payload [tairhash_payload 0000000000000001 ffffffffffffffff]
            r multi
            r restore rk 0 $payload
            r rename plain rk
            r exec
            r exhset probe f v PX 1
            wait_for_condition 100 50 {
                [r exists probe] == 0
            } else {
                fail "active expire did not run"
            }
            assert_equal v [r exhget rk f]
            r del rk
        }
    }

    test {A negative expire or version from an earlier release loads} {
        r select 12
        r flushdb
        # A release that does not check a TTL for overflow stores the sum of an overflowing
        # EXHMSETWITHOPTS TTL and the time as it comes out, which is negative. The field loads as
        # one that has expired.
        r restore rk 0 [tairhash_payload 0000000000000001 800001a2c7f1a2b4]
        assert_equal 1 [r exhlen rk]
        assert_equal 0 [r exhlen rk noexp]
        r exhset rk g v EX 100
        assert_equal {} [r exhget rk f]
        assert_equal 1 [r exhexpire rk g 200]
        assert_equal 1 [r exhdel rk g]
        assert_equal 0 [r exists rk]
        # Sort and slab mode list a database here while its expire index holds an entry.
        assert {![string match {*db12:*} [r info tairhash_ActiveExpiredFields]]}
        # Such a release wraps a version it increments past the maximum. It loads as stored.
        r restore rk 0 [tairhash_payload 8000000000000000 0000000000000000]
        assert_equal {v -9223372036854775808} [r exhgetwithver rk f]
        r del rk
    }

    test {A stale expire index entry does not shadow a later TairHash of the same name} {
        r select 12
        r flushdb
        r exhset k3 f v PX 200
        r pexpire k3 50
        after 100
        r debug reload
        r exhset k3 g v PX 1500
        after 300
        assert_equal 1 [r exhset other f v]
        after 1500
        assert_equal 1 [r exhset other f2 v]
        assert_equal {} [r exhget k3 g]
        assert_equal 0 [r exists k3]
        r del other
    }

    test {EXHSETNX treats an expired field as absent} {
        r select 12
        r del nx
        # More expired fields than one passive expiry pass removes.
        for {set i 1} {$i <= 5} {incr i} {
            r exhset nx f$i v PX [expr {40 + $i}]
        }
        after 200
        assert_equal 1 [r exhsetnx nx f5 new]
        assert_equal new [r exhget nx f5]
        assert_equal 0 [r exhsetnx nx f5 newer]
        r del nx
    }

    test {Passive expiry of fields whose names only the expire index still holds} {
        r select 12
        r flushdb
        # SLAB mode has no passive expiry.
        set passive [expr {[expire_info_field tair_hash_active_expire_mode] ne "slab"}]

        r exhset k live v
        r exhset k f1 v EX 1000
        r exhset k f2 v EX 1000
        # Moving a TTL into the past runs no expiry: f1 and f2 are expired and still in the hash.
        r exhpexpireat k f1 1
        r exhpexpireat k f2 1
        assert_equal 3 [r exhlen k]
        # This write expires them first, through the names the index holds and frees with them.
        r exhset k f3 v
        assert_equal [expr {$passive ? 2 : 4}] [r exhlen k]
        assert_equal 2 [r exhlen k noexp]
        assert_equal {} [r exhget k f1]
        assert_equal {} [r exhget k f2]
        r del k
    }

    test {Full reads leave out an expired field whichever command gave it its TTL} {
        r select 12
        r flushdb
        set reads {exhkeys live exhvals v exhgetall {live v} exhgetallwithver {live v 1}}
        # Each script leaves `dead` as the only field of fr with a TTL, one that has passed.
        set expirers {
            {r exhset fr dead v PX 0}
            {r exhset fr dead v EXAT 1}
            {r exhset fr dead v; r exhexpire fr dead 0}
            {r exhset fr dead v; r exhpexpireat fr dead 1}
            {r exhmsetwithopts fr dead v 0 1000; r exhpexpireat fr dead 1}
            {r exhincrby fr dead 1 PXAT 1}
            {r exhincrbyfloat fr dead 1 EX 0}
            {r exhset fr dead v PXAT 1; r debug reload}
            {r exhset fr dead v PXAT 1; set dump [r dump fr]; r del fr; r restore fr 0 $dump}
        }
        foreach expirer $expirers {
            foreach {read want} $reads {
                r del fr
                r exhset fr live v
                eval $expirer
                # EXHLEN removes nothing, so `dead` is still in the hash for the read.
                assert_equal 1 [r exhlen fr noexp]
                assert_equal 2 [r exhlen fr]
                assert_equal $want [r $read fr]
            }
        }
        # A copy, where the server and the expire mode can make one.
        foreach {read want} $reads {
            r del fr fr2
            r exhset fr live v
            r exhset fr dead v PXAT 1
            if {![catch {r copy fr fr2} copied] && $copied == 1} {
                assert_equal 2 [r exhlen fr2]
                assert_equal $want [r $read fr2]
            }
        }
        r del fr fr2
    }

    test {Full reads leave out an expired field after the TTL of another field went away} {
        r select 12
        r flushdb
        # Each script takes away `other` or its TTL, replaces the value of `dead`, or removes a
        # third field that expired, while `dead` has a TTL. The fields left alive follow it.
        set removers {
            {r exhdel fr other} {live}
            {r exhdelwithver fr other 0} {live}
            {r exhpersist fr other} {live other}
            {r exhset fr other v} {live other}
            {r exhincrby fr other 1} {live other}
            {r exhincrbyfloat fr other 1} {live other}
            {r exhpersist fr other; r exhset fr dead [string repeat x 3000] KEEPTTL} {live other}
            {r exhpersist fr other; r exhset fr gone v PXAT 1; r exhget fr gone} {live other}
            {r exhpersist fr other; r exhset fr gone v PXAT 1; r exhset fr new v} {live new other}
        }
        foreach {remover alive} $removers {
            r del fr
            r exhset fr live v
            r exhset fr other 1 EX 1000
            r exhset fr dead v EX 1000
            eval $remover
            # Moving the TTL into the past runs no expiry, so `dead` stays in the hash for the read.
            assert_equal 1 [r exhpexpireat fr dead 1]
            assert_equal [llength $alive] [r exhlen fr noexp]
            assert {[r exhlen fr] > [llength $alive]}
            assert_equal $alive [lsort [r exhkeys fr]]
        }
        r del fr
    }

    start_server {} {
        r module load $testmodule enable_active_expire 0
        set master [srv 0 client]
        set replica [srv -1 client]
        $replica slaveof [srv 0 host] [srv 0 port]
        wait_for_condition 50 100 {
            [string match {*master_link_status:up*} [$replica info replication]]
        } else {
            fail "Can't turn the instance into a replica"
        }

        test {Passive expire on a replica leaves deletions to the master} {
            $master select 13
            $master del k
            for {set i 1} {$i <= 5} {incr i} {
                $master exhset k f$i v PX 150
            }
            $master wait 1 5000
            after 400
            # The writes run passive expiry on the master, which replicates the deletions; the replica
            # runs the same writes and must leave its expire index for those deletions.
            for {set i 1} {$i <= 3} {incr i} {
                $master exhsetnx other$i f v
            }
            $master wait 1 5000
            assert_equal PONG [$replica ping]
            assert_equal [$master debug digest] [$replica debug digest]
            $replica slaveof no one
        }
    }
}

start_server {tags {"tairhash watch"}} {
    # Without active expire, only the reads under test expire fields and touch keys.
    r module load $testmodule enable_active_expire 0

    test {Reads do not touch watched keys} {
        r del wk
        r exhset wk f v
        r exhset wk g v EX 100
        r watch wk
        r exhget wk f
        r exhgetwithver wk f
        r exhmget wk f g
        r exhmgetwithver wk f g
        r exhver wk f
        r exhttl wk g
        r exhpttl wk g
        r exhexists wk f
        r exhstrlen wk f
        r exhlen wk
        r exhkeys wk
        r exhvals wk
        r exhgetall wk
        r exhgetallwithver wk
        r exhscan wk 0
        r multi
        r ping
        assert_equal PONG [r exec]
    }

    test {A read that expires a field touches watched keys} {
        r del wk
        r exhset wk f v PX 50
        r exhset wk g v
        r watch wk
        wait_for_condition 100 20 {
            [r exhlen wk noexp] == 1
        } else {
            fail "the field did not expire"
        }
        assert_equal {} [r exhget wk f]
        r multi
        r ping
        assert_equal {} [r exec]
    }

    test {A read that expires the last field deletes the key} {
        foreach cmd {exhget exhgetwithver exhver exhexists exhstrlen exhttl} {
            r del wk
            r exhset wk f v PX 50
            wait_for_condition 100 20 {
                [r exhlen wk noexp] == 0
            } else {
                fail "the field did not expire"
            }
            r $cmd wk f
            assert_equal 0 [r exists wk]
        }
    }
}

start_server {tags {"tairhash failed-writes"}} {
    r module load $testmodule

    test {A write that fails creates no hash} {
        r del nk
        catch {r exhincrby nk f 5 MAX 3} err
        assert_match {*overflow*} $err
        catch {r exhincrbyfloat nk f 5 MAX 3} err
        assert_match {*overflow*} $err
        catch {r exhmsetwithopts nk f v 0 notanumber} err
        assert_match {*syntax*} $err
        catch {r exhmset nk} err
        assert_match {*wrong number of arguments*} $err
        catch {r exhmsetwithopts nk} err
        assert_match {*wrong number of arguments*} $err
        assert_equal 0 [r exists nk]
    }

    test {A write that fails after expiring the last field deletes the hash} {
        r del nk
        r exhset nk f 1 PX 50
        after 100
        catch {r exhincrby nk f 5 MAX 3} err
        assert_equal 0 [r exists nk]

        r exhset nk f 1 PX 50
        after 100
        catch {r exhincrbyfloat nk f 5 MAX 3} err
        assert_equal 0 [r exists nk]

        r exhset nk f v PX 50
        after 100
        assert_equal -1 [r exhset nk f v XX]
        assert_equal 0 [r exists nk]

        r exhset nk f v PX 50
        after 100
        assert_equal 0 [r exhpersist nk f]
        assert_equal 0 [r exists nk]

        r exhset nk f v PX 50
        r exhset nk g v
        after 100
        catch {r exhmsetwithopts nk f v 0 0 g v 9 0} err
        assert_match {*version*} $err
        assert_equal {g} [r exhkeys nk]
        r del nk
    }

    test {Expire times that do not fit are rejected} {
        r del ok
        catch {r exhset ok f v EX 9223372036854775} err
        assert_match {*invalid expire*} $err
        catch {r exhset ok f v PX 9223372036854775807} err
        assert_match {*invalid expire*} $err
        catch {r exhset ok f v EXAT 9223372036854775807} err
        assert_match {*invalid expire*} $err
        assert_equal 0 [r exists ok]

        r exhset ok f v
        catch {r exhexpire ok f 9223372036854775} err
        assert_match {*invalid expire*} $err
        catch {r exhpexpire ok f 9223372036854775807} err
        assert_match {*invalid expire*} $err
        catch {r exhincrby ok n 1 EX 9223372036854775} err
        assert_match {*invalid expire*} $err
        catch {r exhmsetwithopts ok a 1 0 9223372036854775 b 2 0 100} err
        assert_match {*invalid expire*} $err
        assert_equal -1 [r exhttl ok f]
        assert_equal {f} [r exhkeys ok]
        r del ok
    }

    test {Writes that would take a version past its maximum are rejected} {
        r del ok
        r exhset ok f 1 ABS 9223372036854775807
        catch {r exhset ok f 2} err
        assert_match {*version would overflow*} $err
        catch {r exhincrby ok f 1} err
        assert_match {*version would overflow*} $err
        catch {r exhincrbyfloat ok f 1} err
        assert_match {*version would overflow*} $err
        catch {r exhexpire ok f 100} err
        assert_match {*version would overflow*} $err
        catch {r exhmset ok f 3 g 4} err
        assert_match {*version would overflow*} $err
        catch {r exhmsetwithopts ok f 3 0 100} err
        assert_match {*version would overflow*} $err
        assert_equal {1 9223372036854775807} [r exhgetwithver ok f]
        assert_equal -1 [r exhttl ok f]
        # A write that sets the version explicitly still applies.
        assert_equal 0 [r exhset ok f 5 ABS 7]
        assert_equal {5 7} [r exhgetwithver ok f]
        r del ok
    }

    test {A batch write checks each field against the increments it gets} {
        r del ok
        # One increment fits, whatever else the write sets.
        r exhset ok f 1 ABS 9223372036854775806
        assert_equal OK [r exhmset ok f 2 g 3]
        assert_equal {2 9223372036854775807} [r exhgetwithver ok f]
        r exhset ok f 1 ABS 9223372036854775806
        assert_equal OK [r exhmsetwithopts ok f 2 0 100 g 3 0 100]
        assert_equal {2 9223372036854775807} [r exhgetwithver ok f]
        # Named twice, f would get two: the whole write is rejected.
        r exhset ok f 1 ABS 9223372036854775806
        set g_before [r exhgetwithver ok g]
        catch {r exhmset ok g 4 f 2 f 3} err
        assert_match {*version would overflow*} $err
        catch {r exhmsetwithopts ok g 4 0 100 f 2 0 100 f 3 0 100} err
        assert_match {*version would overflow*} $err
        assert_equal {1 9223372036854775806} [r exhgetwithver ok f]
        assert_equal $g_before [r exhgetwithver ok g]
        r del ok
    }

    test {EXHDELWITHVER validates every version before deleting} {
        r del nk
        r exhset nk f v
        r exhset nk g v
        catch {r exhdelwithver nk f 1 g notanumber} err
        assert_match {*syntax*} $err
        assert_equal 2 [r exhlen nk]
        r del nk
    }
}

start_server {tags {"tairhash databases"} overrides {databases 32}} {
    r module load $testmodule

    test {Fields expire in databases past the 16th} {
        r select 20
        r del k
        r exhset k f v PX 100
        r exhset k g v
        wait_for_condition 50 100 {
            [r exhlen k] == 1
        } else {
            fail "the field in db 20 was not actively expired"
        }
        assert_match {*db: 20, active_expired_fields: 1,*} [r exhexpireinfo]

        r select 31
        r del m
        r exhset m f v PX 300
        r move m 25
        r select 25
        wait_for_condition 50 100 {
            [r exists m] == 0
        } else {
            fail "the field moved to db 25 was not actively expired"
        }
        r flushall
        r select 9
    }

    start_server {overrides {databases 10}} {
        # A tick may visit 160 databases and there are 10.
        r module load $testmodule active_expire_keys_per_loop 100 active_expire_dbs_per_loop 160

        test {A tick of active expire visits each database once} {
            # 1300 fields that expire together. One visit expires the 100 fields of its budget in
            # scan and sort mode and one slab in slab mode, so the first tick after that must leave
            # fields behind.
            set args {}
            for {set i 0} {$i < 1300} {incr i} {
                lappend args f$i v 0 1
            }
            r exhmsetwithopts k {*}$args
            wait_for_condition 100 50 {
                [set left [r exhlen k]] < 1300
            } else {
                fail "no field was actively expired"
            }
            assert {$left > 0}
        }
    }

    start_server {overrides {databases 17000}} {
        # One tick visits every database.
        r module load $testmodule active_expire_dbs_per_loop 17000

        test {EXHEXPIREINFO reports every database} {
            # One line per database that expired a field: more than a megabyte of them.
            set dbs 17000
            for {set i 0} {$i < $dbs} {incr i} {
                r select $i
                r exhset k f v PX 1
            }
            r select 9
            wait_for_condition 200 100 {
                [regexp -all {db: } [r exhexpireinfo]] == $dbs
            } else {
                fail "not every database reported an expired field"
            }
            assert_match "*db: [expr {$dbs - 1}], active_expired_fields: 1, passive_expired_fields: 0*" [r exhexpireinfo]
        }
    }

    start_server {} {
        test {A module load that rejects its arguments allocates nothing} {
            # What a rejected load left allocated would be unreachable. The leak check and the
            # sanitizers of the test servers report it when this server exits.
            assert_error "*" {r module load $testmodule no_such_option 1}
            assert_equal PONG [r ping]
        }
    }
}

start_server {tags {"tairhash lazyfree"} overrides {appendonly yes}} {
    r module load $testmodule

    test {A hash freed on the lazyfree thread inside a transaction} {
        # More than 64 fields make UNLINK free the hash on the lazyfree thread while EXEC still
        # holds the arguments of the writes queued before it and, for the AOF, what they replicate.
        # A string the hash shared with either is a race on its reference count, which only a
        # thread sanitizer reports; without one this checks no more than that the sequence works.
        set args {}
        for {set i 0} {$i < 100} {incr i} {
            lappend args f$i v$i 0 100
        }
        for {set round 0} {$round < 20} {incr round} {
            r multi
            r exhmsetwithopts lk {*}$args
            r exhset lk extra v EX 100
            r exhpersist lk extra
            r exhincrby lk count 1
            r exhincrbyfloat lk ratio 1.5
            r unlink lk
            r exec
        }
        assert_equal 0 [r exists lk]
        assert_equal PONG [r ping]
    }
}

start_server {tags {"tairhash passive-expire-handles"}} {
    r module load $testmodule enable_active_expire 0

    test {Passive expire closes a key it has no budget left for} {
        # One passive expiry pass removes three fields: k1 takes them all, so k2 is opened and left
        # as it is. The write then deletes k2, which must not still be open from that pass.
        r del k1 k2
        foreach f {a b c} {
            r exhset k1 $f v PX 200
        }
        r exhset k2 f v PX 200
        wait_for_condition 100 20 {
            [r exhlen k2 noexp] == 0
        } else {
            fail "the fields did not expire"
        }
        assert_equal 0 [r exhsetver k2 f 5]
        assert_equal 0 [r exists k2]
        assert_equal PONG [r ping]
    }
}

start_server {tags {"tairhash watch-active-expire"}} {
    r module load $testmodule

    test {Active expire leaves a watched key with nothing to expire alone} {
        r del wk probe
        r exhset wk f v EX 1000
        r watch wk
        # Once active expire has removed the probe, it has also been over wk.
        r exhset probe f v PX 1
        wait_for_condition 100 50 {
            [r exists probe] == 0
        } else {
            fail "active expire did not run"
        }
        r multi
        r ping
        assert_equal PONG [r exec]
    }
}

start_server {tags {"tairhash exhmset"}} {
    r module load $testmodule

    test {EXHMSET keeps no copy of the name of a field it only updates} {
        # A long name, so that a copy left behind in every round shows in used_memory.
        set field [string repeat f 1000]
        r del mk
        for {set i 0} {$i < 1001} {incr i} {
            # The first round is not measured: it sets the hash up and warms the server up.
            if {$i == 1} {
                set used_before [s used_memory]
            }
            r exhdel mk new
            r exhmset mk new v $field v
        }
        assert {[s used_memory] - $used_before < 500000}
        assert_equal 1001 [r exhver mk $field]
    }
}

start_server {tags {"tairhash exhdelrepl"}} {
    r module load $testmodule

    test {EXHDELREPL takes the field out of the expire index} {
        # b expires after a. If a were left in the index when it is deleted, active expire would
        # find a field that is gone at the head of the index and never get to b.
        r del k
        r exhset k a v PX 1000
        r exhset k b v PX 1200
        r exhset k keep v
        r exhdelrepl k a
        wait_for_condition 100 100 {
            [r exhlen k] == 1
        } else {
            fail "b was not actively expired"
        }
        assert_equal v [r exhget k keep]
        r del k
    }

    test {EXHDELREPL deletes the key with its last field} {
        r del k
        r exhset k a v EX 100
        r exhset k b v
        assert_equal 1 [r exhdelrepl k a]
        assert_equal 1 [r exhdelrepl k b]
        assert_equal 0 [r exists k]
    }
}

start_server {tags {"tairhash client-pause"} overrides {appendonly yes}} {
    # With the AOF on, a paused server asserts that no command is propagated.
    r module load $testmodule enable_active_expire 0

    # CLIENT PAUSE WRITE and CLIENT UNPAUSE came with Redis 6.2.
    set server_version [split [s redis_version] .]
    if {[lindex $server_version 0] > 6 || ([lindex $server_version 0] == 6 && [lindex $server_version 1] >= 2)} {
        test {A read does not delete an expired field while clients are paused} {
            r del k
            r exhset k f v PX 100
            r exhset k g v
            wait_for_condition 100 20 {
                [r exhlen k noexp] == 1
            } else {
                fail "the field did not expire"
            }
            r client pause 100000 write
            # The read does not see the field, which stays until the pause is over.
            assert_equal {} [r exhget k f]
            assert_equal 2 [r exhlen k]
            r client unpause
            assert_equal {} [r exhget k f]
            assert_equal 1 [r exhlen k]
            r del k
        }

        start_server {overrides {appendonly yes}} {
            r module load $testmodule active_expire_period 50

            test {Active expire does not run while clients are paused} {
                r del k
                r exhset k f v PX 1000
                r exhset k g v
                r client pause 100000 write
                # The field has to expire during the pause.
                assert_equal 2 [r exhlen k noexp]
                wait_for_condition 200 20 {
                    [r exhlen k noexp] == 1
                } else {
                    fail "the field did not expire"
                }
                # Several periods of the timer.
                after 300
                assert_equal 2 [r exhlen k]
                r client unpause
                wait_for_condition 100 50 {
                    [r exhlen k] == 1
                } else {
                    fail "the field was not actively expired after the pause"
                }
                r del k
            }
        }
    }
}

start_server {tags {"tairhash replay"} overrides {appendonly yes aof-use-rdb-preamble no}} {
    r module load $testmodule enable_active_expire 0

    test {The AOF holds the expire a field has after an increment, KEEPTTL or EXHPERSIST} {
        write_kept_expires r tairhashkey
        r debug loadaof
        assert_kept_expires r tairhashkey
        r del tairhashkey
    }

    test {EXHPERSIST preserves the value and version on AOF replay past the original expiry} {
        r del k probe
        set value "left\x00right"
        r exhset k p $value ABS 42 PX 1000
        assert_equal 1 [r exhpersist k p]

        # A later field with the same TTL expires after p's original deadline.
        r exhset probe f v PX 1000
        wait_for_condition 200 20 {
            [r exhlen probe noexp] == 0
        } else {
            fail "the original TTL did not pass"
        }
        r debug loadaof
        assert_equal [list $value 42] [r exhgetwithver k p]
        assert_equal -1 [r exhpttl k p]
        r del k probe
    }

    # A server tells a module that it is loading since Redis 5.0.6, and that a command comes from
    # its master since 5.0.4.
    set server_version [split [s redis_version] .]
    if {[lindex $server_version 0] > 5 || [lindex $server_version 2] >= 6} {
        test {Fields do not expire while the AOF is loaded} {
            r del k probe
            # The AOF holds the write that gave f its TTL and the one that extended it. It is
            # loaded after the first TTL has passed, which the probe, set later with the same TTL,
            # shows.
            r exhset k f v PX 1000
            r exhset probe f v PX 1000
            assert_equal 1 [r exhpexpire k f 100000]
            wait_for_condition 200 20 {
                [r exhlen probe noexp] == 0
            } else {
                fail "the first TTL did not pass"
            }
            r debug loadaof
            assert_equal v [r exhget k f]
            assert {[r exhpttl k f] > 90000}
            # Loading left the expired probe alone; expiry takes it afterwards.
            assert_equal 1 [r exhlen probe]
            assert_equal {} [r exhget probe f]
            assert_equal 0 [r exists probe]
            r del k
        }

        test {The AOF replays a write over expired fields after their deletions} {
            write_over_expired_fields r
            r debug loadaof
            assert_written_over_expired_fields r
            r del nx mset setver
        }

        start_server {} {
            r module load $testmodule enable_active_expire 0
            set master [srv 0 client]
            set replica [srv -1 client]
            $replica slaveof [srv 0 host] [srv 0 port]
            wait_for_condition 50 100 {
                [string match {*master_link_status:up*} [$replica info replication]]
            } else {
                fail "Can't turn the instance into a replica"
            }

            test {A replica applies a write over expired fields after their deletions} {
                write_over_expired_fields $master
                $master wait 1 5000
                assert_written_over_expired_fields $replica
                assert_equal [$master debug digest] [$replica debug digest]
                # The replica's AOF holds what it applied.
                $replica debug loadaof
                assert_written_over_expired_fields $replica
                $master del nx mset setver
            }

            test {A replica applies its master's writes to a field its own clock has expired} {
                $master del k
                $master exhset k f v PX 1000
                $master exhset k g v PX 1000
                wait_for_condition 50 100 {
                    [$replica exhlen k] == 2
                } else {
                    fail "the replica did not get the fields"
                }
                # The replica is held up past the TTL the fields have now, and so applies what the
                # master did to them in time only after that TTL.
                $replica deferred 1
                $replica debug sleep 1.5
                assert_equal 1 [$master exhpexpire k f 100000]
                assert_equal 1 [$master exhpexpire k g 100000]
                assert_equal 1 [$master exhsetver k g 9]
                $replica read
                $replica deferred 0
                wait_for_condition 50 100 {
                    [$replica exhver k g] == 9
                } else {
                    fail "the replica did not apply the master's writes"
                }
                assert_equal v [$replica exhget k f]
                assert {[$replica exhpttl k f] > 90000}
                assert_equal [$master exhver k f] [$replica exhver k f]
                $master del k
                $replica slaveof no one
            }
        }
    }
}

