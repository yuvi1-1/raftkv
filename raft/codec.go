package raft

import (
	"encoding/binary"
	"errors"
)

// ErrCorrupt is returned when decoding malformed bytes.
var ErrCorrupt = errors.New("raft: corrupt encoding")

// Encoder appends a compact binary encoding to a buffer.
type Encoder struct{ B []byte }

func (e *Encoder) U64(v uint64) { e.B = binary.AppendUvarint(e.B, v) }
func (e *Encoder) U8(v uint8)   { e.B = append(e.B, v) }
func (e *Encoder) Bool(v bool) {
	if v {
		e.B = append(e.B, 1)
	} else {
		e.B = append(e.B, 0)
	}
}
func (e *Encoder) Bytes(b []byte) { e.U64(uint64(len(b))); e.B = append(e.B, b...) }

// Decoder reads what Encoder wrote. Errors are sticky.
type Decoder struct {
	B   []byte
	Err error
}

func (d *Decoder) U64() uint64 {
	if d.Err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.B)
	if n <= 0 {
		d.Err = ErrCorrupt
		return 0
	}
	d.B = d.B[n:]
	return v
}

func (d *Decoder) U8() uint8 {
	if d.Err != nil {
		return 0
	}
	if len(d.B) < 1 {
		d.Err = ErrCorrupt
		return 0
	}
	v := d.B[0]
	d.B = d.B[1:]
	return v
}

func (d *Decoder) Bool() bool { return d.U8() == 1 }

func (d *Decoder) Bytes() []byte {
	n := d.U64()
	if d.Err != nil {
		return nil
	}
	if uint64(len(d.B)) < n {
		d.Err = ErrCorrupt
		return nil
	}
	b := append([]byte(nil), d.B[:n]...)
	d.B = d.B[n:]
	return b
}

func (e *Encoder) Entry(x Entry) {
	e.U64(x.Term)
	e.U64(x.Index)
	e.U8(uint8(x.Type))
	e.Bytes(x.Data)
}

func (d *Decoder) Entry() Entry {
	return Entry{Term: d.U64(), Index: d.U64(), Type: EntryType(d.U8()), Data: d.Bytes()}
}

func (e *Encoder) Snapshot(s *Snapshot) {
	e.U64(s.Index)
	e.U64(s.Term)
	e.U64(uint64(len(s.Conf.Voters)))
	for _, v := range s.Conf.Voters {
		e.U64(v)
	}
	e.Bytes(s.Data)
}

func (d *Decoder) Snapshot() *Snapshot {
	s := &Snapshot{Index: d.U64(), Term: d.U64()}
	n := d.U64()
	if n > 1<<16 {
		d.Err = ErrCorrupt
		return nil
	}
	for i := uint64(0); i < n && d.Err == nil; i++ {
		s.Conf.Voters = append(s.Conf.Voters, d.U64())
	}
	s.Data = d.Bytes()
	return s
}

// EncodeMessage serializes m.
func EncodeMessage(m Message) []byte {
	e := &Encoder{}
	e.U8(uint8(m.Type))
	e.U64(m.From)
	e.U64(m.To)
	e.U64(m.Term)
	e.U64(m.LogTerm)
	e.U64(m.Index)
	e.U64(m.Commit)
	e.Bool(m.Reject)
	e.U64(m.RejectHint)
	e.U64(m.ReadSeq)
	e.U64(uint64(len(m.Entries)))
	for _, x := range m.Entries {
		e.Entry(x)
	}
	e.Bool(m.Snapshot != nil)
	if m.Snapshot != nil {
		e.Snapshot(m.Snapshot)
	}
	return e.B
}

// DecodeMessage parses bytes produced by EncodeMessage.
func DecodeMessage(b []byte) (Message, error) {
	d := &Decoder{B: b}
	m := Message{
		Type: MsgType(d.U8()), From: d.U64(), To: d.U64(), Term: d.U64(),
		LogTerm: d.U64(), Index: d.U64(), Commit: d.U64(), Reject: d.Bool(),
		RejectHint: d.U64(), ReadSeq: d.U64(),
	}
	n := d.U64()
	if n > 1<<20 {
		return Message{}, ErrCorrupt
	}
	for i := uint64(0); i < n && d.Err == nil; i++ {
		m.Entries = append(m.Entries, d.Entry())
	}
	if d.Bool() {
		m.Snapshot = d.Snapshot()
	}
	if d.Err != nil {
		return Message{}, d.Err
	}
	return m, nil
}
