package htnstratum

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/term"
)

// ---- styled text ----------------------------------------------------------

// seg is a run of plain ASCII text with one ANSI style ("" = none).
type seg struct {
	s   string
	sgr string
}

type line []seg

func plain(s string) line { return line{{s, ""}} }

func styled(s, sgr string) line { return line{{s, sgr}} }

// fit cuts or pads the line to exactly w columns and adds the colour codes.
func (l line) fit(w int, color bool) string {
	var b strings.Builder
	used := 0
	for _, sg := range l {
		if used >= w {
			break
		}
		s := sg.s
		if used+len(s) > w {
			s = s[:w-used]
		}
		used += len(s)
		if color && sg.sgr != "" {
			b.WriteString("\x1b[" + sg.sgr + "m" + s + "\x1b[0m")
		} else {
			b.WriteString(s)
		}
	}
	if used < w {
		b.WriteString(strings.Repeat(" ", w-used))
	}
	return b.String()
}

func cell(s string, w int, right bool) string {
	if len(s) > w {
		if w > 1 {
			return s[:w-1] + "~"
		}
		return s[:w]
	}
	if right {
		return strings.Repeat(" ", w-len(s)) + s
	}
	return s + strings.Repeat(" ", w-len(s))
}

func shortDuration(d time.Duration) string {
	d = d.Round(time.Second)
	switch {
	case d >= 48*time.Hour:
		return fmt.Sprintf("%dd%02dh", int(d.Hours())/24, int(d.Hours())%24)
	case d >= time.Hour:
		return fmt.Sprintf("%dh%02dm", int(d.Hours()), int(d.Minutes())%60)
	case d >= time.Minute:
		return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}

func formatDiff(d float64) string {
	if d == 0 {
		return "-"
	}
	return strconv.FormatFloat(d, 'g', 4, 64)
}

// ---- the stats table (also printed to the log when the interface is off) ---

type column struct {
	title string
	width int
	right bool
	keep  int // columns with the lowest value are dropped first on narrow screens
	value func(r WorkerRow) string
}

var statsColumns = []column{
	{"worker", 22, false, 100, func(r WorkerRow) string {
		if r.Conns > 1 {
			return fmt.Sprintf("%s (x%d)", r.Name, r.Conns)
		}
		return r.Name
	}},
	{"miner", 16, false, 10, func(r WorkerRow) string { return r.Miner }},
	{"share diff", 10, true, 30, func(r WorkerRow) string { return formatDiff(r.Diff) }},
	{"5 min", 12, true, 90, func(r WorkerRow) string { return stringifyHashrate(r.Rate5m) }},
	{"1 hour", 12, true, 80, func(r WorkerRow) string { return stringifyHashrate(r.Rate1h) }},
	{"24 hours", 12, true, 40, func(r WorkerRow) string { return stringifyHashrate(r.Rate24h) }},
	{"acc/stale/inv", 17, true, 70, func(r WorkerRow) string {
		return fmt.Sprintf("%d/%d/%d", r.Accepted, r.Stale, r.Invalid)
	}},
	{"stale", 6, true, 20, func(r WorkerRow) string { return fmt.Sprintf("%.1f%%", r.StalePct()) }},
	{"blocks", 6, true, 60, func(r WorkerRow) string { return strconv.FormatInt(r.Blocks, 10) }},
	{"uptime", 8, true, 50, func(r WorkerRow) string { return shortDuration(r.Uptime) }},
}

func columnsFor(width int) []column {
	cols := append([]column(nil), statsColumns...)
	for {
		total := 1
		for _, c := range cols {
			total += c.width + 1
		}
		if total <= width || len(cols) <= 2 {
			return cols
		}
		drop := 0
		for i, c := range cols {
			if c.keep < cols[drop].keep {
				drop = i
			}
		}
		cols = append(cols[:drop], cols[drop+1:]...)
	}
}

func tableRow(cols []column, r WorkerRow) string {
	var b strings.Builder
	b.WriteString(" ")
	for _, c := range cols {
		b.WriteString(cell(c.value(r), c.width, c.right))
		b.WriteString(" ")
	}
	return b.String()
}

func tableLines(snap Snapshot, width, maxRows int, scroll int) (header line, rows []line, total line, more int) {
	cols := columnsFor(width)
	var h strings.Builder
	h.WriteString(" ")
	for _, c := range cols {
		h.WriteString(cell(c.title, c.width, c.right))
		h.WriteString(" ")
	}
	header = styled(h.String(), "1;36")
	list := snap.Rows
	if scroll > len(list) {
		scroll = len(list)
	}
	list = list[scroll:]
	if maxRows > 0 && len(list) > maxRows {
		more = len(list) - maxRows
		list = list[:maxRows]
	}
	for _, r := range list {
		style := ""
		if r.Conns == 0 {
			style = "2" // nobody connected on this row
		} else if r.LastShare > 5*time.Minute {
			style = "33"
		}
		rows = append(rows, styled(tableRow(cols, r), style))
	}
	t := snap.Total
	t.Name = fmt.Sprintf("total (%d)", len(snap.Rows))
	t.Miner = ""
	t.Conns = 0
	total = styled(tableRow(cols, t), "1")
	return
}

// renderStatsTable is the plain table for logs.
func renderStatsTable(snap Snapshot, width, maxRows int, color bool) []string {
	rule := strings.Repeat("-", width)
	header, rows, total, _ := tableLines(snap, width, maxRows, 0)
	out := []string{rule, header.fit(width, color), rule}
	for _, r := range rows {
		out = append(out, strings.TrimRight(r.fit(width, color), " "))
	}
	out = append(out, rule, strings.TrimRight(total.fit(width, color), " "), rule)
	out = append(out, fmt.Sprintf(" network %s   difficulty %.2f   %s %s",
		stringifyHashrate(snap.NetHashrate/1e9), snap.NetDiff, bridgeName, version))
	return out
}

// ---- settings screen ------------------------------------------------------

type settingItem struct {
	label   string
	about   string // what it does, in plain words (wrapped on screen)
	matters string // how much it matters, one sentence
	level   int    // settingImportant, settingSometimes or settingDisplay
	restart bool
	get     func(c BridgeConfig) string
	toggle  func(c *BridgeConfig)                 // for on/off items
	set     func(c *BridgeConfig, s string) error // for typed items
}

const (
	settingImportant = iota // changes whether or how well you mine
	settingSometimes        // changes readings or load, not earnings
	settingDisplay          // the screen or log only
)

var levelStyle = map[int]string{settingImportant: "1;31", settingSometimes: "1;33", settingDisplay: "32"}

// wrapText breaks s into lines of at most w columns, at spaces.
func wrapText(s string, w int) []string {
	if w < 20 {
		w = 20
	}
	var out []string
	cur := ""
	for _, word := range strings.Fields(s) {
		if cur != "" && len(cur)+1+len(word) > w {
			out = append(out, cur)
			cur = word
			continue
		}
		if cur != "" {
			cur += " "
		}
		cur += word
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

var settingItems = []settingItem{
	{label: "Auto-tune share difficulty", level: 1,
		about:   "Your rigs report their work to the bridge as 'shares'. The share difficulty decides how much work goes into each one. With auto-tune on, the bridge sets this for every rig by itself, so a phone and a big rig both report at a sensible rate. It never goes higher than the network difficulty, so no block is ever missed because of it. Off: every rig uses the 'Starting share difficulty' below and keeps it.",
		matters: "Only affects the hashrate readings, not what you earn. Leave it on.",
		get:     func(c BridgeConfig) string { return onOff(c.AutoTune || c.VarDiff) },
		toggle: func(c *BridgeConfig) {
			on := !(c.AutoTune || c.VarDiff)
			c.AutoTune, c.VarDiff = on, false
		}},
	{label: "Shares per minute to aim for", level: 1,
		about:   "How often each rig reports in, when auto-tune is on. The bridge works out a rig's hashrate by counting its shares, like timing a runner by counting laps: more shares give steadier, more accurate numbers sooner. Each share costs the bridge a little work (about 40 microseconds), so even a few hundred a minute is no load. A rig with a big share of the network may not be able to go lower than about 20, because each share is already a full block try.",
		matters: "Only affects how smooth the hashrate numbers are, not what you earn. 20-60 is good.",
		get:     func(c BridgeConfig) string { return strconv.Itoa(int(c.SharesPerMin)) },
		set: func(c *BridgeConfig, s string) error {
			n, err := strconv.Atoi(s)
			if err != nil || n < 1 || n > 600 {
				return fmt.Errorf("enter a number from 1 to 600")
			}
			c.SharesPerMin = uint(n)
			return nil
		}},
	{label: "Starting share difficulty", level: 1,
		about:   "The share difficulty a rig gets the moment it connects. With auto-tune on, the bridge replaces it within a minute or two, so it hardly matters. With auto-tune off, every rig keeps this for good: too low and fast rigs flood the bridge, too high and slow rigs show no hashrate. Difficulty 1 = about 4.29 GH of work per share.",
		matters: "Hardly matters with auto-tune on. Leave it at 0.02.",
		get:     func(c BridgeConfig) string { return formatDiff(c.MinShareDiff) },
		set: func(c *BridgeConfig, s string) error {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil || f < tuneMinDiff || f > 1e9 {
				return fmt.Errorf("enter a difficulty, for example 0.02")
			}
			c.MinShareDiff = f
			return nil
		}},
	{label: "Solo difficulty (blocks only)", level: 1,
		about:   "On: rigs only report results good enough to be a block, so the bridge hears from each rig far less often and the hashrate numbers jump about and take longer to settle. Off: rigs also report smaller results (shares), which is what the hashrate numbers come from. Blocks are found and sent to the node exactly the same either way.",
		matters: "Does not change what you earn. Off gives steadier hashrate numbers.",
		get:     func(c BridgeConfig) string { return onOff(c.SoloMining) },
		toggle:  func(c *BridgeConfig) { c.SoloMining = !c.SoloMining }},
	{label: "Main node", level: 0,
		about:   "The Hoosat node (HTND) the bridge gets work from and sends your blocks to, as address:port (usually port 42420). If it is wrong or down, and there is no working backup node, your rigs sit idle.",
		matters: "Important. Your rigs only mine while this (or a backup) is working and synced.",
		get:     func(c BridgeConfig) string { return c.RPCServer },
		set: func(c *BridgeConfig, s string) error {
			if !strings.Contains(s, ":") {
				return fmt.Errorf("enter host:port, for example 192.168.1.10:42420")
			}
			c.RPCServer = strings.TrimSpace(s)
			return nil
		}},
	{label: "Backup nodes", level: 0,
		about:   "Spare nodes, like backup pools in a miner, separated by commas. If the main node stops or falls out of sync, the bridge moves to the first working backup, and moves back when the main node is healthy again. Empty = no backup: if the main node fails, mining stops until it is back.",
		matters: "Worth setting if you have a second node. Keeps you mining when the main node fails.",
		get: func(c BridgeConfig) string {
			if len(c.BackupNodes) == 0 {
				return "(none)"
			}
			return strings.Join(c.BackupNodes, ", ")
		},
		set: func(c *BridgeConfig, s string) error {
			list := cleanNodeList(strings.Split(s, ","))
			for _, n := range list {
				if !strings.Contains(n, ":") {
					return fmt.Errorf("%q is not host:port", n)
				}
			}
			c.BackupNodes = list
			return nil
		}},
	{label: "Block wait time", level: 0,
		about:   "The Hoosat network adds about 5 blocks a second, and each time your rigs need fresh work. The node is meant to tell the bridge whenever that happens, but it misses some (about 1 in 4 when measured). So if the node has been quiet for this long, the bridge asks it for new work itself. Higher values mean rigs sometimes keep working on out-of-date work, which gives stale shares and lost blocks. 100ms is the lowest allowed.",
		matters: "Important. Leave it at 100ms.",
		get:     func(c BridgeConfig) string { return c.BlockWaitTime.String() },
		set: func(c *BridgeConfig, s string) error {
			d, err := time.ParseDuration(s)
			if err != nil || d < minBlockWaitTime || d > 10*time.Second {
				return fmt.Errorf("enter a time from 100ms to 10s")
			}
			c.BlockWaitTime = d
			return nil
		}},
	{label: "Template cache time", level: 0,
		about:   "A template is the work order the bridge gets from the node and hands to a rig. With a cache, the bridge reuses one work order for all rigs on the same wallet for this long, instead of asking the node for each rig. That only helps a node serving hundreds of rigs. With blocks every fifth of a second, reused work goes out of date quickly, and the block explorer can no longer show which rig found each block. 0s = off.",
		matters: "Leave it at 0s unless you run hundreds of rigs on one wallet.",
		get:     func(c BridgeConfig) string { return c.GbtCacheTTL.String() },
		set: func(c *BridgeConfig, s string) error {
			d, err := time.ParseDuration(s)
			if err != nil || d < 0 || d > 5*time.Second {
				return fmt.Errorf("enter a time from 0s to 5s")
			}
			c.GbtCacheTTL = d
			return nil
		}},
	{label: "Share counts cover", level: 2,
		about:   "What the acc/stale/inv numbers in the worker table count: the last 24 hours, or everything since the rig connected.",
		matters: "Display only. Changes nothing about mining.",
		get: func(c BridgeConfig) string {
			if c.RollingStats {
				return "last 24 h"
			}
			return "since connect"
		},
		toggle: func(c *BridgeConfig) { c.RollingStats = !c.RollingStats }},
	{label: "Remove disconnected miners", level: 2,
		about:   "On: a rig's row disappears from the table when it disconnects. Off: it stays, so you can see a rig has dropped out.",
		matters: "Display only. Changes nothing about mining.",
		get:     func(c BridgeConfig) string { return onOff(c.RemoveDisconnectedFromStats) },
		toggle:  func(c *BridgeConfig) { c.RemoveDisconnectedFromStats = !c.RemoveDisconnectedFromStats }},
	{label: "Log difficulty changes", level: 2,
		about:   "Writes a line in the log each time auto-tune changes a rig's share difficulty. Useful for checking auto-tune; otherwise it just fills the log.",
		matters: "Log only. Changes nothing about mining.",
		get:     func(c BridgeConfig) string { return onOff(c.VarDiffStats) },
		toggle:  func(c *BridgeConfig) { c.VarDiffStats = !c.VarDiffStats }},
	{label: "Owl when a block is found", level: 2,
		about:   "Shows the owl animation on the main screen when a block is found, at most once a minute. Press O on the main screen to see it any time.",
		matters: "Display only. Changes nothing about mining.",
		get:     func(c BridgeConfig) string { return onOff(c.BlockAnimation) },
		toggle:  func(c *BridgeConfig) { c.BlockAnimation = !c.BlockAnimation }},
	{label: "Stratum port", restart: true, level: 0,
		about:   "The address and port your rigs connect to (in a miner: stratum+tcp://this-machine:port). :5555 means port 5555 on every network address of this machine. If you change it, every rig has to be pointed at the new port. Takes effect after you save (W) and restart the bridge.",
		matters: "Important. Rigs can only connect here. Only change it if you also change your rigs.",
		get:     func(c BridgeConfig) string { return c.StratumPort },
		set: func(c *BridgeConfig, s string) error {
			if !strings.Contains(s, ":") {
				return fmt.Errorf("enter :port or address:port, for example :5555")
			}
			c.StratumPort = strings.TrimSpace(s)
			return nil
		}},
	{label: "Prometheus port", restart: true, level: 2,
		about:   "Serves the bridge's numbers for Prometheus/Grafana dashboards, for example :2114. Empty = off. Takes effect after you save (W) and restart the bridge.",
		matters: "Only needed if you use Grafana dashboards.",
		get: func(c BridgeConfig) string {
			if c.PromPort == "" {
				return "(off)"
			}
			return c.PromPort
		},
		set: func(c *BridgeConfig, s string) error { c.PromPort = strings.TrimSpace(s); return nil }},
}

// ---- the interface --------------------------------------------------------

const (
	viewMain = iota
	viewSettings
	viewLog
)

type key int

const (
	keyNone key = iota
	keyUp
	keyDown
	keyEnter
	keyEsc
	keyBackspace
	keyCtrlC
	keyPgUp
	keyPgDn
	keyRune // a printable character; see tui.key's r argument
)

type tui struct {
	b       *Bridge
	color   bool
	view    int
	sel     int
	editing bool
	editBuf string
	msg     string
	msgBad  bool
	msgTime time.Time
	confirm bool // waiting for y/n after Q
	scroll  int

	owlStart time.Time
	owlEvent BlockEvent
}

func (t *tui) say(msg string, bad bool) {
	t.msg, t.msgBad, t.msgTime = msg, bad, time.Now()
}

func (t *tui) owlActive(now time.Time) bool {
	return !t.owlStart.IsZero() && now.Sub(t.owlStart) < owlSeconds*time.Second
}

func (t *tui) startOwl(ev BlockEvent) {
	t.owlEvent = ev
	t.owlStart = time.Now()
}

// handleKey processes one key press. It returns true when the user quits.
func (t *tui) handleKey(k key, r rune) bool {
	if k == keyCtrlC {
		return true
	}
	if t.confirm {
		t.confirm = false
		if k == keyRune && (r == 'y' || r == 'Y') {
			return true
		}
		t.say("", false)
		return false
	}
	if t.editing {
		switch k {
		case keyEsc:
			t.editing = false
		case keyBackspace:
			if len(t.editBuf) > 0 {
				t.editBuf = t.editBuf[:len(t.editBuf)-1]
			}
		case keyEnter:
			item := settingItems[t.sel]
			var err error
			t.b.Settings.Update(func(c *BridgeConfig) { err = item.set(c, strings.TrimSpace(t.editBuf)) })
			if err != nil {
				t.say(err.Error(), true)
				return false
			}
			t.editing = false
			t.changed(item)
		case keyRune:
			if r >= 32 && r < 127 && len(t.editBuf) < 200 {
				t.editBuf += string(r)
			}
		}
		return false
	}

	lower := r
	if k == keyRune && r >= 'A' && r <= 'Z' {
		lower = r + 32
	}
	switch t.view {
	case viewSettings:
		switch {
		case k == keyUp:
			t.sel = (t.sel + len(settingItems) - 1) % len(settingItems)
		case k == keyDown:
			t.sel = (t.sel + 1) % len(settingItems)
		case k == keyEnter || (k == keyRune && r == ' '):
			item := settingItems[t.sel]
			if item.toggle != nil {
				t.b.Settings.Update(item.toggle)
				t.changed(item)
			} else {
				t.editing = true
				t.editBuf = item.get(t.b.Settings.Get())
				if strings.HasPrefix(t.editBuf, "(") {
					t.editBuf = ""
				}
			}
		case k == keyRune && lower == 'w':
			if err := t.b.Settings.Save(); err != nil {
				t.say("could not save: "+err.Error(), true)
			} else {
				t.say("saved to "+t.b.Settings.Path(), false)
			}
		case k == keyEsc || (k == keyRune && (lower == 'b' || lower == 's' || lower == 'q')):
			t.view = viewMain
		}
	case viewLog:
		switch {
		case k == keyUp:
			t.scroll++
		case k == keyDown:
			if t.scroll > 0 {
				t.scroll--
			}
		case k == keyPgUp:
			t.scroll += 15
		case k == keyPgDn:
			t.scroll -= 15
			if t.scroll < 0 {
				t.scroll = 0
			}
		case k == keyEsc || (k == keyRune && (lower == 'b' || lower == 'l' || lower == 'q')):
			t.view = viewMain
			t.scroll = 0
		}
	default:
		switch {
		case k == keyRune && lower == 's':
			t.view = viewSettings
		case k == keyRune && lower == 'l':
			t.view = viewLog
			t.scroll = 0
		case k == keyRune && lower == 'o':
			ev, ok := t.b.lastBlock()
			if !ok {
				ev = BlockEvent{Worker: "nobody yet (this is a preview)", Time: time.Now()}
			}
			t.startOwl(ev)
		case k == keyUp:
			if t.scroll > 0 {
				t.scroll--
			}
		case k == keyDown:
			t.scroll++
		case k == keyRune && lower == 'q':
			t.confirm = true
			t.say("Stop the bridge? Miners will lose their connection. Press Y to stop, any other key to carry on.", true)
		}
	}
	return false
}

func (t *tui) changed(item settingItem) {
	if item.restart {
		t.say("changed - press W to save, then restart the bridge for it to take effect", false)
	} else {
		t.say("applied - press W to keep it after a restart", false)
	}
}

func (t *tui) headerLines(w int, now time.Time, snap Snapshot) []line {
	cfg := t.b.Settings.Get()
	title := fmt.Sprintf(" %s %s", bridgeTitle, version)
	right := fmt.Sprintf("up %s   stratum %s   %s ", shortDuration(now.Sub(t.b.started)), cfg.StratumPort, now.Format("15:04:05"))
	gap := w - len(title) - len(right)
	if gap < 1 {
		gap = 1
	}
	out := []line{{{title, "1;33"}, {strings.Repeat(" ", gap) + right, ""}}}

	// node line
	nodes := t.b.api.nodes.status()
	nodeLine := line{{" node  ", "1"}}
	ready, down := 0, 0
	found := false
	for i, n := range nodes {
		if n.Active {
			found = true
			state, style := "synced", "32"
			if !n.Connected {
				state, style = "not answering", "1;31"
			} else if !n.Synced {
				state, style = "syncing", "33"
			}
			role := "main"
			if i > 0 {
				role = fmt.Sprintf("backup %d", i)
				if style == "32" {
					style = "33"
				}
			}
			nodeLine = append(nodeLine, seg{fmt.Sprintf("%s  %s, %s", n.Addr, role, state), style})
			if n.Connected {
				nodeLine = append(nodeLine, seg{fmt.Sprintf("  %d ms", n.Latency.Milliseconds()), "2"})
			}
		} else if n.Connected && n.Synced {
			ready++
		} else {
			down++
		}
	}
	if !found {
		nodeLine = append(nodeLine, seg{"no node is answering - mining is paused", "1;31"})
	}
	if len(nodes) > 1 {
		others := fmt.Sprintf("   other nodes: %d ready", ready)
		style := "2"
		if down > 0 {
			others += fmt.Sprintf(", %d down", down)
			style = "33"
		}
		nodeLine = append(nodeLine, seg{others, style})
	}
	out = append(out, nodeLine)

	// network line
	ours := snap.Total.Rate5m * 1e9
	netLine := line{{" net   ", "1"}, {fmt.Sprintf("%s  difficulty %.2f", stringifyHashrate(snap.NetHashrate/1e9), snap.NetDiff), ""}}
	if snap.NetHashrate > 0 && ours > 0 {
		share := ours / snap.NetHashrate
		netLine = append(netLine, seg{fmt.Sprintf("   ours %s = %.2f%% of the network, about %.0f blocks a day",
			stringifyHashrate(ours/1e9), share*100, share*bps*86400), "36"})
	}
	out = append(out, netLine)

	mode := "auto-tune on, aiming for " + strconv.Itoa(int(cfg.SharesPerMin)) + " shares a minute per miner"
	if cfg.SoloMining {
		mode = "solo difficulty: miners report blocks only, hashrate readings are off"
	} else if !cfg.autoTune() {
		mode = "fixed share difficulty " + formatDiff(cfg.MinShareDiff)
	}
	last := ""
	if ev, ok := t.b.lastBlock(); ok {
		last = fmt.Sprintf("   last block %s ago by %s", shortDuration(now.Sub(ev.Time)), ev.Worker)
	}
	out = append(out, line{{" mode  ", "1"}, {mode, ""}, {last, "1;32"}})
	return out
}

func (t *tui) footer(w int, keys string) []line {
	msg := line{{"", ""}}
	if t.msg != "" && (t.confirm || time.Since(t.msgTime) < 8*time.Second) {
		style := "32"
		if t.msgBad {
			style = "1;33"
		}
		msg = styled(" "+t.msg, style)
	}
	unsaved := ""
	if t.b.Settings.Unsaved() {
		unsaved = "   (settings changed, not saved)"
	}
	return []line{msg, {{" " + keys, "7"}, {unsaved, "33"}}}
}

// render draws the whole screen as h lines of w columns.
func (t *tui) render(w, h int, now time.Time) []string {
	if w < 40 {
		w = 40
	}
	if h < 12 {
		h = 12
	}
	rule := styled(strings.Repeat("-", w), "2")
	var lines []line
	var foot []line

	switch t.view {
	case viewSettings:
		cfg := t.b.Settings.Get()
		lines = append(lines, styled(fmt.Sprintf(" %s %s - settings", bridgeTitle, version), "1;33"), rule)
		for i, item := range settingItems {
			marker := "   "
			style := ""
			if i == t.sel {
				marker = " > "
				style = "1;36"
			}
			value := item.get(cfg)
			if i == t.sel && t.editing {
				value = "[" + t.editBuf + "_]"
			}
			note := ""
			if item.restart {
				note = "  (needs restart)"
			}
			lines = append(lines, line{{marker + cell(item.label, 30, false) + " ", style}, {value, "1"}, {note, "2"}})
		}
		item := settingItems[t.sel]
		lines = append(lines, rule, styled(" "+item.label, "1"))
		for _, l := range wrapText(item.about, min(w-2, 100)) {
			lines = append(lines, styled(" "+l, "36"))
		}
		lines = append(lines, line{{" How much it matters: ", "1"}, {item.matters, levelStyle[item.level]}}, rule)
		lines = append(lines, styled(" nodes, in the order they are used", "1"))
		for i, n := range t.b.api.nodes.status() {
			state, style := "ready (synced)", "32"
			if !n.Connected {
				state, style = "down", "31"
				if n.Err != "" {
					state += ": " + n.Err
				}
			} else if !n.Synced {
				state, style = "answering, not synced", "33"
			}
			use := "  "
			if n.Active {
				use = "* "
			}
			lines = append(lines, line{{fmt.Sprintf("  %s%d. %s  ", use, i+1, cell(n.Addr, 26, false)), ""}, {state, style}})
		}
		lines = append(lines, plain("  * = the node in use"))
		keys := "Up/Down choose   Enter change   W save to config file   Esc back"
		if t.editing {
			keys = "type the new value   Enter accept   Esc cancel"
		}
		foot = t.footer(w, keys)

	case viewLog:
		lines = append(lines, styled(fmt.Sprintf(" %s %s - log", bridgeTitle, version), "1;33"), rule)
		room := h - 4
		all := t.b.logs.tail(room + t.scroll)
		if len(all) > room {
			all = all[:room]
		}
		for _, l := range all {
			lines = append(lines, plain(" "+l))
		}
		foot = t.footer(w, "Up/Down/PgUp/PgDn scroll   Esc back")

	default:
		snap := t.b.shares.snapshot()
		lines = append(lines, t.headerLines(w, now, snap)...)
		lines = append(lines, rule)
		logRoom := 5
		if h < 26 {
			logRoom = 2
		}
		// header(4) rule tablehead rule ... rule total rule log... footer(2)
		tableRoom := h - len(lines) - 5 - logRoom - 2
		if tableRoom < 1 {
			tableRoom = 1
		}
		if t.owlActive(now) {
			frame := owlFrame(int(now.Sub(t.owlStart).Seconds()*owlFPS), t.owlEvent, t.b.shares.overall.BlocksFound.Load())
			room := tableRoom + 4
			top := (room - len(frame)) / 2
			pad := strings.Repeat(" ", max((w-owlBoxWidth)/2, 0))
			for i := 0; i < room; i++ {
				if i >= top && i-top < len(frame) && top >= 0 {
					lines = append(lines, append(line{{pad, ""}}, frame[i-top]...))
				} else if top < 0 && i < len(frame) {
					lines = append(lines, append(line{{pad, ""}}, frame[i]...))
				} else {
					lines = append(lines, plain(""))
				}
			}
		} else {
			if t.scroll > len(snap.Rows)-1 {
				t.scroll = max(len(snap.Rows)-1, 0)
			}
			header, rows, total, more := tableLines(snap, w, tableRoom, t.scroll)
			lines = append(lines, header, rule)
			if len(rows) == 0 {
				rows = append(rows, styled(" no miners connected yet - point them at this machine, port "+t.b.Settings.Get().StratumPort, "33"))
			}
			lines = append(lines, rows...)
			for i := len(rows); i < tableRoom; i++ {
				lines = append(lines, plain(""))
			}
			if more > 0 {
				lines[len(lines)-1] = styled(fmt.Sprintf(" ... %d more below (Down to scroll)", more), "2")
			}
			lines = append(lines, rule, total)
		}
		lines = append(lines, rule)
		for _, l := range t.b.logs.tail(logRoom) {
			lines = append(lines, styled(" "+l, "2"))
		}
		foot = t.footer(w, "S settings   L log   O owl   Up/Down scroll   Q quit")
	}

	// body, padded so the footer sits on the last two lines
	bodyRoom := h - len(foot)
	out := make([]string, 0, h)
	for i := 0; i < bodyRoom; i++ {
		if i < len(lines) {
			out = append(out, lines[i].fit(w, t.color))
		} else {
			out = append(out, strings.Repeat(" ", w))
		}
	}
	for _, f := range foot {
		out = append(out, f.fit(w, t.color))
	}
	return out
}

// ---- terminal plumbing ----------------------------------------------------

func terminalAvailable() bool {
	return term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd()))
}

// parseKeys turns the bytes of one read from the terminal into key presses.
func parseKeys(buf []byte, emit func(k key, r rune)) {
	for i := 0; i < len(buf); i++ {
		c := buf[i]
		switch {
		case c == 0x1b:
			if i+2 < len(buf) && (buf[i+1] == '[' || buf[i+1] == 'O') {
				switch buf[i+2] {
				case 'A':
					emit(keyUp, 0)
				case 'B':
					emit(keyDown, 0)
				case '5':
					emit(keyPgUp, 0)
				case '6':
					emit(keyPgDn, 0)
				}
				i += 2
				for i+1 < len(buf) && buf[i] != '~' && (buf[i] < 'A' || buf[i] > 'Z') {
					i++ // rest of a longer sequence
				}
			} else {
				emit(keyEsc, 0)
			}
		case c == 3:
			emit(keyCtrlC, 0)
		case c == '\r' || c == '\n':
			emit(keyEnter, 0)
		case c == 0x7f || c == 8:
			emit(keyBackspace, 0)
		case c >= 32 && c < 127:
			emit(keyRune, rune(c))
		}
	}
}

type keyPress struct {
	k key
	r rune
}

func runTUI(ctx context.Context, b *Bridge) error {
	fd := int(os.Stdin.Fd())
	old, err := term.MakeRaw(fd)
	if err != nil {
		return fmt.Errorf("could not take over the terminal: %w", err)
	}
	restoreVT := enableVT()
	out := bufio.NewWriterSize(os.Stdout, 64*1024)
	out.WriteString("\x1b[?1049h\x1b[?25l\x1b[2J")
	out.Flush()
	defer func() {
		out.WriteString("\x1b[0m\x1b[?25h\x1b[?1049l")
		out.Flush()
		restoreVT()
		term.Restore(fd, old)
	}()

	keys := make(chan keyPress, 32)
	go func() {
		buf := make([]byte, 64)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				parseKeys(buf[:n], func(k key, r rune) { keys <- keyPress{k, r} })
			}
			if err != nil {
				return
			}
		}
	}()

	t := &tui{b: b, color: os.Getenv("NO_COLOR") == ""}
	draw := func() {
		w, h, err := term.GetSize(int(os.Stdout.Fd()))
		if err != nil || w <= 0 || h <= 0 {
			w, h = 120, 30
		}
		out.WriteString("\x1b[H")
		for i, l := range t.render(w, h, time.Now()) {
			if i > 0 {
				out.WriteString("\r\n")
			}
			out.WriteString(l)
		}
		out.Flush()
	}

	slow := time.NewTicker(500 * time.Millisecond)
	defer slow.Stop()
	fast := time.NewTicker(time.Second / owlFPS)
	defer fast.Stop()
	draw()
	for {
		select {
		case <-ctx.Done():
			return nil
		case kp := <-keys:
			if t.handleKey(kp.k, kp.r) {
				return nil
			}
			draw()
		case ev := <-b.blockCh:
			// Only on the main screen, never over a playing owl, and at most one
			// automatic owl per owlCooldown: a fast farm finds blocks every second,
			// and switching screens on each one made Settings and Log unusable.
			now := time.Now()
			if b.Settings.Get().BlockAnimation && t.view == viewMain && !t.owlActive(now) &&
				(t.owlStart.IsZero() || now.Sub(t.owlStart) >= owlCooldown) {
				t.startOwl(ev)
			}
			draw()
		case <-fast.C:
			if t.owlActive(time.Now()) {
				draw()
			}
		case <-slow.C:
			draw()
		}
	}
}
