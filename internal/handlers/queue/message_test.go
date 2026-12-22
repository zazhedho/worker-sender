package queue

import "testing"

func TestAttemptHeaderTypes(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		present bool
		isRetry bool
		valid   bool
		want    int
	}{
		{name: "int", value: 2, present: true, isRetry: true, valid: true, want: 2},
		{name: "int32", value: int32(3), present: true, isRetry: true, valid: true, want: 3},
		{name: "int64", value: int64(4), present: true, isRetry: true, valid: true, want: 4},
		{name: "absent", valid: true},
		{name: "string", value: "2", present: true, isRetry: true},
		{name: "float", value: float64(2), present: true, isRetry: true},
		{name: "negative", value: int32(-1), present: true, isRetry: true},
		{name: "too large", value: int64(1 << 31), present: true, isRetry: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			delivery := &deliveryStub{headers: map[string]any{"x-sender-attempt": test.value}}
			if !test.present {
				delivery.headers = nil
			}
			got, isRetry, valid := NewMessage(delivery).Attempt()
			if got != test.want || isRetry != test.isRetry || valid != test.valid {
				t.Fatalf("Attempt = (%d, %t, %t), want (%d, %t, %t)", got, isRetry, valid, test.want, test.isRetry, test.valid)
			}
		})
	}
}

type deliveryStub struct {
	headers map[string]any
}

func (d *deliveryStub) Body() []byte { return []byte("body") }
func (d *deliveryStub) Header(name string) (any, bool) {
	value, ok := d.headers[name]
	return value, ok
}
func (*deliveryStub) Ack() error           { return nil }
func (*deliveryStub) NackRequeue() error   { return nil }
func (*deliveryStub) RejectDiscard() error { return nil }
