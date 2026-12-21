package emulator

import (
	"context"
	"errors"
	"fmt"
)

// ec2WriteJournal records the records one EC2 request writes and deletes, each with what its key
// held before, so a request whose store fails part way through its writes can put back what it
// had already changed and leave state as the request found it.
//
// The VPC endpoint operations (#1718) use it the same way: every check runs, and every address
// is allocated in the request's [ec2AddrTxn], before the first write; then each write goes
// through the journal — the client token ([ec2WriteJournal.recordClientToken]) and a seeded
// countdown's restart ([ec2WriteJournal.delIn]) among them — the address books last
// ([ec2WriteJournal.commitAddresses]), and a write that fails hands its error to
// [ec2WriteJournal.fail]. The caller holds whatever locks guard
// the records it writes for the whole of that, so no other request sees a record the journal
// then restores.
type ec2WriteJournal struct {
	p     *EC2Plugin
	ctx   context.Context
	prior []ec2JournalEntry
}

// ec2JournalEntry is one key a journal changed and what it held before.
type ec2JournalEntry struct {
	namespace, key string

	// data is the record the key held, nil when it held none.
	data []byte
}

// newWriteJournal starts an empty journal.
func (p *EC2Plugin) newWriteJournal(ctx context.Context) *ec2WriteJournal {
	return &ec2WriteJournal{p: p, ctx: ctx}
}

// remember records what key, in namespace, holds before the journal changes it.
func (j *ec2WriteJournal) remember(namespace, key string) error {
	data, err := j.p.state.Get(j.ctx, namespace, key)
	if err != nil {
		return fmt.Errorf("ec2 read %s before writing it: %w", key, err)
	}
	j.prior = append(j.prior, ec2JournalEntry{namespace: namespace, key: key, data: data})
	return nil
}

// put writes v under key.
func (j *ec2WriteJournal) put(key string, v any) error {
	if err := j.remember(ec2Namespace, key); err != nil {
		return err
	}
	return j.p.putEC2Record(j.ctx, key, v)
}

// del deletes key.
func (j *ec2WriteJournal) del(key string) error {
	return j.delIn(ec2Namespace, key)
}

// delIn deletes key from namespace, which holds records outside the EC2 namespace a request
// changes, such as a seeded countdown's counter ([progression.counterKey]).
func (j *ec2WriteJournal) delIn(namespace, key string) error {
	if err := j.remember(namespace, key); err != nil {
		return err
	}
	if err := j.p.state.Delete(j.ctx, namespace, key); err != nil {
		return fmt.Errorf("ec2 delete %s: %w", key, err)
	}
	return nil
}

// commitAddresses writes the address books txn changed, in place of [ec2AddrTxn.commit], so a
// later failure restores them with the records whose addresses they hold.
func (j *ec2WriteJournal) commitAddresses(txn *ec2AddrTxn) error {
	for _, subnetID := range txn.dirty {
		if err := j.put(ec2AddressBookKey(txn.acct, txn.reg, subnetID), txn.books[subnetID]); err != nil {
			return fmt.Errorf("ec2 address book: %w", err)
		}
	}
	txn.dirty = nil
	return nil
}

// fail restores every key the journal changed, newest first, and returns err, joined with any
// restore that failed.
func (j *ec2WriteJournal) fail(err error) error {
	var restoreErrs []error
	for i := len(j.prior) - 1; i >= 0; i-- {
		e := j.prior[i]
		var restoreErr error
		if e.data == nil {
			restoreErr = j.p.state.Delete(j.ctx, e.namespace, e.key)
		} else {
			restoreErr = j.p.state.Put(j.ctx, e.namespace, e.key, e.data)
		}
		if restoreErr != nil {
			restoreErrs = append(restoreErrs, fmt.Errorf("ec2 restore %s: %w", e.key, restoreErr))
		}
	}
	j.prior = nil
	if len(restoreErrs) == 0 {
		return err
	}
	return errors.Join(append([]error{err}, restoreErrs...)...)
}
