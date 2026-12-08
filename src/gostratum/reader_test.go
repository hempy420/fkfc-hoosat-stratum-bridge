package gostratum

import "testing"

// A message cut in two by the network must come out whole. The old reader
// parsed each read on its own, failed on the halves and dropped the miner.
func TestSplitLinesJoinsBrokenMessages(t *testing.T) {
	var pending []byte
	var got []string
	feed := func(chunk string) {
		var lines [][]byte
		pending, lines = splitLines(pending, []byte(chunk))
		for _, l := range lines {
			got = append(got, string(l))
		}
	}
	feed(`{"id":1,"method":"mining.sub`)
	if len(got) != 0 {
		t.Fatalf("half a message was delivered: %q", got)
	}
	feed("mit\"}\n{\"id\":2}\n\x00\n{\"id\":")
	feed("3}\r\n")
	want := []string{`{"id":1,"method":"mining.submit"}`, `{"id":2}`, `{"id":3}`}
	if len(got) != len(want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("message %d = %q, want %q", i, got[i], want[i])
		}
	}
	if len(pending) != 0 {
		t.Errorf("%d bytes left over", len(pending))
	}
}
