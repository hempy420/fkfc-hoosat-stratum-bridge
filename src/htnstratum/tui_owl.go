package htnstratum

import (
	"fmt"
	"strings"
	"time"
)

// The owl. Three wing positions, all the same size.
var owlDown = []string{
	`          ,___,          `,
	`          (O,O)          `,
	`         /)   (\         `,
	`        //|   |\\        `,
	`       ///|   |\\\       `,
	`          "---"          `,
	`         --m-m--         `,
}

var owlMid = []string{
	`          ,___,          `,
	`   ====== (O,O) ======   `,
	`    =====/)   (\=====    `,
	`          |   |          `,
	`          |   |          `,
	`          "---"          `,
	`         --m-m--         `,
}

var owlUp = []string{
	`    \\\   ,___,   ///    `,
	`     \\\  (O,O)  ///     `,
	`      \\\/)   (\///      `,
	`          |   |          `,
	`          |   |          `,
	`          "---"          `,
	`         --m-m--         `,
}

const (
	owlFPS     = 8
	owlSeconds = 7
	// owlCooldown: least time from one automatic owl to the next (O ignores it).
	owlCooldown = 60 * time.Second
	owlBoxWidth = 56
)

var owlSparkles = []byte("*+.'o")

// owlFrame draws frame n of the block-found animation: the owl flaps and
// hoots, sparkles fall around it, and the block details sit underneath.
func owlFrame(n int, ev BlockEvent, session int64) []line {
	wings := [][]string{owlDown, owlMid, owlUp, owlMid}[n%4]
	eyes := "(O,O)"
	switch {
	case n%16 == 9 || n%16 == 10:
		eyes = "(-,-)" // blink
	case n%4 == 2:
		eyes = "(^,^)"
	}
	hoot := ""
	if (n/4)%2 == 0 {
		hoot = "HOO!"
	}

	var out []line
	sparkRow := func(row int) string {
		b := []byte(strings.Repeat(" ", owlBoxWidth))
		for i := 0; i < 5; i++ {
			pos := (row*17 + i*23 + n*(3+i)) % owlBoxWidth
			b[pos] = owlSparkles[(row+i+n/2)%len(owlSparkles)]
		}
		return string(b)
	}
	sparkCodes := []string{"1;33", "1;36", "1;35", "1;32"}

	out = append(out, line{{sparkRow(0), sparkCodes[n%4]}})
	for i, art := range wings {
		art = strings.Replace(art, "(O,O)", eyes, 1)
		pad := (owlBoxWidth - len(art)) / 2
		side := sparkRow(i + 1)
		left := side[:pad]
		right := side[pad+len(art):]
		if i == 0 && hoot != "" {
			if (n/8)%2 == 0 {
				right = "  " + hoot + right[len(hoot)+2:]
			} else {
				left = left[:len(left)-len(hoot)-2] + hoot + "  "
			}
		}
		out = append(out, line{
			{left, sparkCodes[(n+i)%4]},
			{art, "1;33"},
			{right, sparkCodes[(n+i+1)%4]},
		})
	}
	out = append(out, line{{sparkRow(9), sparkCodes[(n+2)%4]}})

	banner := "H O O T !   B L O C K   F O U N D"
	stars := "* * *"
	if n%2 == 1 {
		stars = " * * "
	}
	out = append(out, line{{centerText(stars+"  "+banner+"  "+stars, owlBoxWidth), "1;32"}})
	who := ev.Worker
	if who == "" {
		who = "a miner"
	}
	out = append(out, line{{centerText(fmt.Sprintf("by %s   blue score %d", who, ev.BlueScore), owlBoxWidth), "1"}})
	if len(ev.Hash) >= 16 {
		out = append(out, line{{centerText("hash "+ev.Hash[:16]+"...", owlBoxWidth), "2"}})
	}
	out = append(out, line{{centerText(fmt.Sprintf("block %d since the bridge started", session), owlBoxWidth), ""}})
	return out
}

func centerText(s string, w int) string {
	if len(s) >= w {
		return s[:w]
	}
	left := (w - len(s)) / 2
	return strings.Repeat(" ", left) + s + strings.Repeat(" ", w-len(s)-left)
}
