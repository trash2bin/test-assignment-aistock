package marking

import "testing"

func TestBarcodeFromCode(t *testing.T) {
	cases := map[string]string{
		"010203001155821221F3xlNu9H98C8Y938BJ9": "2030011558212",
		"0102072459579862216L4HNQMtIXpzO93ZJ7F": "2072459579862",
		"0102049989868681218TKcSYNfLH3kA93HJAy": "2049989868681",
		"мусор":                                 "",
		"01abcdefghijklmn21":                    "",
	}
	for raw, want := range cases {
		if got := BarcodeFromCode(raw); got != want {
			t.Fatalf("BarcodeFromCode(%q) = %q, ожидалось %q", raw, got, want)
		}
	}
}

func TestPickMatchesOnlySameBarcode(t *testing.T) {
	codes := []Code{
		{Raw: "code-for-M", Barcode: "2030011558212"},
		{Raw: "code-for-L", Barcode: "2028589391133"},
	}

	if code, ok := pick(codes, nil, "2028589391133"); !ok || code.Raw != "code-for-L" {
		t.Fatalf("код подобран неверно: %+v ok=%v", code, ok)
	}
	if _, ok := pick(codes, nil, "2072459579862"); ok {
		t.Fatal("для чужого баркода код подбирать нельзя")
	}
	if _, ok := pick(codes, map[string]bool{"code-for-L": true}, "2028589391133"); ok {
		t.Fatal("занятый код повторно выдавать нельзя")
	}
}
