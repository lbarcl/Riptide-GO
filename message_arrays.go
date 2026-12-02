package riptide

func addArray[T any](m *Message, values []T, add func(T), includeLength []bool) *Message {
	if len(includeLength) == 0 || includeLength[0] {
		m.AddVarULong(uint64(len(values)))
	}
	for _, v := range values {
		add(v)
	}
	return m
}

func getArray[T any](m *Message, amount []int, get func() T) []T {
	n := 0
	if len(amount) == 0 {
		n = int(m.GetVarULong())
	} else {
		n = amount[0]
	}
	if n < 0 || n > m.UnreadBits() {
		panic("invalid array length")
	}
	result := make([]T, n)
	for i := range result {
		result[i] = get()
	}
	return result
}

func (m *Message) AddSBytes(v []int8, includeLength ...bool) *Message {
	return addArray(m, v, func(x int8) { m.AddSByte(x) }, includeLength)
}
func (m *Message) GetSBytes(amount ...int) []int8 {
	return getArray(m, amount, m.GetSByte)
}
func (m *Message) AddBools(v []bool, includeLength ...bool) *Message {
	return addArray(m, v, func(x bool) { m.AddBool(x) }, includeLength)
}
func (m *Message) GetBools(amount ...int) []bool {
	return getArray(m, amount, m.GetBool)
}
func (m *Message) AddShorts(v []int16, includeLength ...bool) *Message {
	return addArray(m, v, func(x int16) { m.AddShort(x) }, includeLength)
}
func (m *Message) GetShorts(amount ...int) []int16 {
	return getArray(m, amount, m.GetShort)
}
func (m *Message) AddUShorts(v []uint16, includeLength ...bool) *Message {
	return addArray(m, v, func(x uint16) { m.AddUShort(x) }, includeLength)
}
func (m *Message) GetUShorts(amount ...int) []uint16 {
	return getArray(m, amount, m.GetUShort)
}
func (m *Message) AddInts(v []int32, includeLength ...bool) *Message {
	return addArray(m, v, func(x int32) { m.AddInt(x) }, includeLength)
}
func (m *Message) GetInts(amount ...int) []int32 {
	return getArray(m, amount, m.GetInt)
}
func (m *Message) AddUInts(v []uint32, includeLength ...bool) *Message {
	return addArray(m, v, func(x uint32) { m.AddUInt(x) }, includeLength)
}
func (m *Message) GetUInts(amount ...int) []uint32 {
	return getArray(m, amount, m.GetUInt)
}
func (m *Message) AddLongs(v []int64, includeLength ...bool) *Message {
	return addArray(m, v, func(x int64) { m.AddLong(x) }, includeLength)
}
func (m *Message) GetLongs(amount ...int) []int64 {
	return getArray(m, amount, m.GetLong)
}
func (m *Message) AddULongs(v []uint64, includeLength ...bool) *Message {
	return addArray(m, v, func(x uint64) { m.AddULong(x) }, includeLength)
}
func (m *Message) GetULongs(amount ...int) []uint64 {
	return getArray(m, amount, m.GetULong)
}
func (m *Message) AddFloats(v []float32, includeLength ...bool) *Message {
	return addArray(m, v, func(x float32) { m.AddFloat(x) }, includeLength)
}
func (m *Message) GetFloats(amount ...int) []float32 {
	return getArray(m, amount, m.GetFloat)
}
func (m *Message) AddDoubles(v []float64, includeLength ...bool) *Message {
	return addArray(m, v, func(x float64) { m.AddDouble(x) }, includeLength)
}
func (m *Message) GetDoubles(amount ...int) []float64 {
	return getArray(m, amount, m.GetDouble)
}
func (m *Message) AddStrings(v []string, includeLength ...bool) *Message {
	return addArray(m, v, func(x string) { m.AddString(x) }, includeLength)
}
func (m *Message) GetStrings(amount ...int) []string {
	return getArray(m, amount, m.GetString)
}

type MessageSerializable interface {
	Serialize(*Message)
	Deserialize(*Message)
}

func (m *Message) AddSerializable(value MessageSerializable) *Message {
	value.Serialize(m)
	return m
}

func GetSerializable[T MessageSerializable](m *Message, create func() T) T {
	value := create()
	value.Deserialize(m)
	return value
}

func (m *Message) AddSerializables(values []MessageSerializable, includeLength ...bool) *Message {
	return addArray(m, values, func(x MessageSerializable) { m.AddSerializable(x) }, includeLength)
}

func GetSerializables[T MessageSerializable](m *Message, create func() T, amount ...int) []T {
	return getArray(m, amount, func() T { return GetSerializable(m, create) })
}
