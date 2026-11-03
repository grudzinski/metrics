package metrics

import (
	"math"
	"testing"
)

func TestAppendEscapedMeasurementEscapesCommaSpaceBackslashNotEquals(t *testing.T) {
	got := appendEscaped(nil, `a,b c\d=e`, measurementSpecial)
	if want := `a\,b\ c\\d=e`; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendEscapedTagEscapesCommaSpaceEqualsBackslash(t *testing.T) {
	got := appendEscaped(nil, `a,b c\d=e\`, tagSpecial)
	if want := `a\,b\ c\\d\=e\\`; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendTagWritesNewlineInValueAsUnderscore(t *testing.T) {
	got := appendTag(nil, "path", "\n/status?\n\npizza\n")
	if want := `,path=_/status?__pizza_`; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendTagOmitsEmptyValue(t *testing.T) {
	got := appendTag([]byte("m"), "region", "")
	if want := "m"; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendTagKeepsLeadingUnderscoreAndHashInValue(t *testing.T) {
	got := appendTag(nil, "k", "_#v")
	if want := ",k=_#v"; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendFieldWritesSignedIntegerWithSuffix(t *testing.T) {
	got := appendField(nil, "min", math.MinInt64)
	got = appendField(got, "max", math.MaxInt64)
	if want := "min=-9223372036854775808i,max=9223372036854775807i,"; string(got) != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestCheckWritableNamePanics(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "newline", input: "a\nb"},
		{name: "leading underscore", input: "_a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			checkPanics(t, func() {
				checkWritableName("tag key", test.input)
			})
		})
	}
}

func TestCheckWritableNameAcceptsEscapableCharacters(t *testing.T) {
	checkWritableName("tag key", `a,b c=d\e#`)
}
