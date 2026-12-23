package position

import "testing"

// MySQL reads tags without regard to case and writes them in lowercase.
func TestGTIDTagsAreCaseInsensitive(t *testing.T) {
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	got := MustGTID(uuid + ":blue:1:BLUE:2")
	if want := MustGTID(uuid + ":blue:1-2"); got.Compare(want) != 0 {
		t.Fatalf("parsed as %s, want %s", got, want)
	}
}
