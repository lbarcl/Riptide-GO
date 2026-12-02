package riptide

// bitfield mirrors the 1024-bit maximum receive window used by Riptide's
// reliable sequencer. Bit positions are one-based, as in the C# implementation.
type bitfield struct {
	words [16]uint64
	count int
}

func (b *bitfield) shift(amount int) bool {
	if amount <= 0 {
		return false
	}
	if b.count+amount > 1024 {
		for b.count > 0 && b.isSet(b.count) {
			b.count--
		}
	}
	discarded := b.count+amount > 1024
	wordShift, bitShift := amount/64, uint(amount%64)
	for i := len(b.words) - 1; i >= 0; i-- {
		source := i - wordShift
		var value uint64
		if source >= 0 {
			value = b.words[source] << bitShift
			if bitShift > 0 && source > 0 {
				value |= b.words[source-1] >> (64 - bitShift)
			}
		}
		b.words[i] = value
	}
	b.count += amount
	if b.count > 1024 {
		b.count = 1024
	}
	return discarded
}

func (b *bitfield) isSet(position int) bool {
	if position < 1 || position > b.count {
		return true
	}
	index := position - 1
	return b.words[index/64]&(uint64(1)<<uint(index%64)) != 0
}

func (b *bitfield) set(position int) {
	if position < 1 || position > 1024 {
		return
	}
	index := position - 1
	b.words[index/64] |= uint64(1) << uint(index%64)
}
