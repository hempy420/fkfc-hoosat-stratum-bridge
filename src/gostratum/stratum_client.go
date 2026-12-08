package gostratum

import (
	"bytes"
	"net"
	"os"
	"time"

	"github.com/pkg/errors"
	"go.uber.org/zap"
)

// maxLineLen bounds what one connection can make the bridge buffer while it
// waits for the end of a line.
const maxLineLen = 64 * 1024

func spawnClientListener(ctx *StratumContext, connection net.Conn, s *StratumListener) error {
	defer ctx.Disconnect()
	// A panic in a handler must cost this miner its connection, not take down
	// the whole bridge and every other miner with it.
	defer func() {
		if r := recover(); r != nil {
			ctx.Logger.Error("panic in stratum client handler", zap.Any("panic", r), zap.Stack("stack"))
		}
	}()

	buf := make([]byte, 16*1024)
	var pending []byte
	for {
		n, err := readChunk(connection, buf)
		if n > 0 {
			var lines [][]byte
			pending, lines = splitLines(pending, buf[:n])
			for _, line := range lines {
				event, uerr := UnmarshalEvent(string(line))
				if uerr != nil {
					ctx.Logger.Error("error unmarshalling event", zap.String("raw", string(line)))
					return uerr
				}
				if herr := s.HandleEvent(ctx, event); herr != nil {
					ctx.Logger.Debug("handler error", zap.Error(herr))
					return herr
				}
			}
			if len(pending) > maxLineLen {
				return errors.New("line from miner exceeds the maximum length")
			}
		}
		if ctx.parentContext != nil && ctx.parentContext.Err() != nil {
			return ctx.parentContext.Err() // parent context cancelled
		}
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				continue // expected timeout, lets the loop notice a cancelled context
			}
			ctx.Logger.Debug("error reading from socket", zap.Error(err))
			return err
		}
	}
}

func readChunk(connection net.Conn, buf []byte) (int, error) {
	if err := connection.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return 0, err
	}
	return connection.Read(buf)
}

// splitLines appends chunk to the bytes left over from earlier reads and
// returns the complete lines plus the unfinished remainder. A line that is cut
// in two by the network is therefore joined again instead of being parsed (and
// rejected) as two broken halves, which used to drop the miner's connection.
func splitLines(pending, chunk []byte) (rest []byte, lines [][]byte) {
	pending = append(pending, chunk...)
	for {
		i := bytes.IndexByte(pending, '\n')
		if i < 0 {
			break
		}
		line := bytes.TrimSpace(bytes.ReplaceAll(pending[:i], []byte{0}, nil))
		pending = pending[i+1:]
		if len(line) > 0 {
			lines = append(lines, append([]byte(nil), line...))
		}
	}
	// copy the remainder so the consumed part of the buffer can be freed
	return append([]byte(nil), pending...), lines
}
