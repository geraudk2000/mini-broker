package broker

import (
	"testing"
)

func TestNewQueue(t *testing.T) {

	q := NewQueue()

	want := 0
	got := q.Len()

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

}

func TestPut(t *testing.T) {

	q := NewQueue()
	q.Put(10)

	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}
	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

}

func TestGet(t *testing.T) {

	q := NewQueue()
	//q.items = append(q.items, 10, 20, 30)
	q.Put(10)

	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

	if q.Len() != 0 {
		t.Error("expected to be empty")
	}

}

func TestFifo(t *testing.T) {

	q := NewQueue()
	q.Put(10)
	q.Put(20)
	q.Put(30)
	expected := []int{10, 20, 30}

	for i := 0; i < len(expected); i++ {

		want, wantOk := expected[i], true
		got, ok := q.Get()

		if got != want {
			t.Errorf("expected %d, got %d", want, got)
		}
		if ok != wantOk {
			t.Errorf("expected %t, got %t", wantOk, ok)
		}

	}

	want, wantOk := 0, false
	got, ok := q.Get()

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}
	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

}
func TestReuseQueue(t *testing.T) {

	q := NewQueue()
	q.Put(10)
	got, ok := q.Get()
	want, wantOk := 10, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

	if q.Len() != 0 {
		t.Error("expected to be empty")
	}

	q.Put(20)
	if q.Len() != 1 {
		t.Error("expected to have one item")
	}
	got, ok = q.Get()
	want, wantOk = 20, true

	if got != want {
		t.Errorf("expected %d, got %d", want, got)
	}

	if ok != wantOk {
		t.Errorf("expected %t, got %t", wantOk, ok)
	}

}
