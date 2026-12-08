package htnstratum

import "testing"

func TestSettingDescriptions(t *testing.T) {
	for _, it := range settingItems {
		if it.about == "" || it.matters == "" {
			t.Errorf("%q has no description", it.label)
		}
		if _, ok := levelStyle[it.level]; !ok {
			t.Errorf("%q has unknown level %d", it.label, it.level)
		}
	}
}

func TestWrapText(t *testing.T) {
	got := wrapText("aaa bbb ccc ddd eee fff ggg hhh iii jjj", 20)
	for _, l := range got {
		if len(l) > 20 {
			t.Errorf("line too long: %q", l)
		}
	}
	if len(got) != 2 {
		t.Errorf("want 2 lines, got %d: %q", len(got), got)
	}
}
