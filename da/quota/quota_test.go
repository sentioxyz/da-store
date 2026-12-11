package quota

import (
	"testing"
	"time"
)

func TestChargeSpendsBothBucketsOrNothing(t *testing.T) {
	limiter, err := New(Config{PutsPerSecond: 1, PutsBurst: 2, BytesPerSecond: 100, BytesBurst: 1000})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	limiter.now = func() time.Time { return now }

	if d := limiter.Charge("a", 1, 600); !d.Allowed {
		t.Fatalf("first = %+v", d)
	}
	// 400 bytes left: refused on bytes, and the put token is not spent.
	d := limiter.Charge("a", 1, 600)
	if d.Allowed || d.Dimension != DimensionBytes || d.RetryAfter != 2*time.Second {
		t.Fatalf("second = %+v", d)
	}
	if d := limiter.Charge("a", 1, 0); !d.Allowed {
		t.Fatalf("zero-byte put = %+v", d)
	}
	// Both puts spent now.
	d = limiter.Charge("a", 1, 0)
	if d.Allowed || d.Dimension != DimensionPuts || d.RetryAfter != time.Second {
		t.Fatalf("third = %+v", d)
	}
	// Other keys are independent.
	if d := limiter.Charge("b", 2, 1000); !d.Allowed {
		t.Fatalf("other key = %+v", d)
	}
	now = now.Add(2 * time.Second)
	if d := limiter.Charge("a", 1, 600); !d.Allowed {
		t.Fatalf("after refill = %+v", d)
	}
	// Refill is capped at the burst.
	now = now.Add(time.Hour)
	if d := limiter.Charge("a", 3, 0); d.Allowed {
		t.Fatalf("over burst = %+v", d)
	}
}

func TestConfigValidate(t *testing.T) {
	for _, cfg := range []Config{
		{},
		{PutsPerSecond: 1, PutsBurst: 1, BytesPerSecond: 0, BytesBurst: 1},
		{PutsPerSecond: 1, PutsBurst: 0, BytesPerSecond: 1, BytesBurst: 1},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%+v accepted", cfg)
		}
	}
}
