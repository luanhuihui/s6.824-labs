package lock

import (
	"6.5840/kvtest1"
	"6.5840/kvsrv1/rpc"
	"time"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	lockname string
	owner    string
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{
		ck:       ck,
		lockname: lockname,
		owner:    kvtest.RandValue(20),
	}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		value, version, err := lk.ck.Get(lk.lockname)

		canAcquire := false

		switch {
		case err == rpc.ErrNoKey:
			version = 0
			canAcquire = true

		case err == rpc.OK && value == "":
			canAcquire = true
		}

		if canAcquire {
			putErr := lk.ck.Put(
				lk.lockname,
				lk.owner,
				version,
			)

			if putErr == rpc.OK {
				return
			}

			if putErr == rpc.ErrMaybe {
				currentValue, _, getErr := lk.ck.Get(lk.lockname)
				if getErr == rpc.OK && currentValue == lk.owner {
					return
				}
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	// Your code here
	for {
		value, version, err := lk.ck.Get(lk.lockname)

		if err == rpc.ErrNoKey {
			return
		}

		if err != rpc.OK {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		if value != lk.owner {
			return
		}

		putErr := lk.ck.Put(
			lk.lockname,
			"",
			version,
		)

		if putErr == rpc.OK || putErr == rpc.ErrMaybe {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}
}
