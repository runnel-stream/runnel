// Command zipserve serves one zip archive over plain HTTP with range
// support, for the zip rills' end-to-end test (test/kind/ziprills_test.go).
// The archive is made at start, in memory, and holds:
//
//	note.txt   a line of text (deflate)
//	clip.avi   a 2-second Motion-JPEG AVI of plain-colour frames, no face
//	           in it (store)
//
// GET or HEAD /a.zip serves it through http.ServeContent, which answers a
// Range request with 206 and Content-Range (the total size included); only
// requests with a Range header are logged, not the readiness probe's. With
// -write-clip <file> or -write-zip <file> it writes the clip or the archive
// to the file and exits, to check them outside the cluster.
package main

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"flag"
	"image"
	"image/color"
	"image/jpeg"
	"log"
	"net/http"
	"os"
	"time"
)

const (
	// The clip: clipFrames frames of clipW x clipH at clipFPS.
	clipW, clipH = 160, 120
	clipFPS      = 10
	clipFrames   = 2 * clipFPS
	// noteText is note.txt's content.
	noteText = "zipserve: a note in the archive\n"
)

// modified is every member's time: fixed, so the archive is the same bytes
// on every start.
var modified = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func main() {
	log.SetFlags(0)
	listen := flag.String("listen", ":8080", "address to serve /a.zip on")
	writeClip := flag.String("write-clip", "", "write the clip to this file and exit")
	writeZip := flag.String("write-zip", "", "write the archive to this file and exit")
	flag.Parse()

	clip, err := makeClip()
	if err != nil {
		log.Fatalf("zipserve: the clip: %v", err)
	}
	archive, err := makeZip(clip)
	if err != nil {
		log.Fatalf("zipserve: the archive: %v", err)
	}
	switch {
	case *writeClip != "":
		if err := os.WriteFile(*writeClip, clip, 0o644); err != nil {
			log.Fatalf("zipserve: %v", err)
		}
		return
	case *writeZip != "":
		if err := os.WriteFile(*writeZip, archive, 0o644); err != nil {
			log.Fatalf("zipserve: %v", err)
		}
		return
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/a.zip", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if rg := r.Header.Get("Range"); rg != "" { // not the readiness probe's GETs
			log.Printf("zipserve: %s %s Range %q", r.Method, r.URL.Path, rg)
		}
		http.ServeContent(w, r, "a.zip", modified, bytes.NewReader(archive))
	})
	log.Printf("zipserve: serving /a.zip (%d bytes, clip %d bytes) on %s", len(archive), len(clip), *listen)
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

// makeZip writes note.txt (deflate) and clip.avi (store).
func makeZip(clip []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, m := range []struct {
		name   string
		method uint16
		data   []byte
	}{
		{"note.txt", zip.Deflate, []byte(noteText)},
		{"clip.avi", zip.Store, clip},
	} {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: m.name, Method: m.method, Modified: modified})
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(m.data); err != nil {
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// makeClip encodes clipFrames plain-colour JPEG frames, each a shade
// darker than the one before, into an AVI.
func makeClip() ([]byte, error) {
	frames := make([][]byte, clipFrames)
	for i := range frames {
		img := image.NewRGBA(image.Rect(0, 0, clipW, clipH))
		c := color.RGBA{R: 40, G: uint8(200 - 5*i), B: 120, A: 255}
		for y := 0; y < clipH; y++ {
			for x := 0; x < clipW; x++ {
				img.SetRGBA(x, y, c)
			}
		}
		var b bytes.Buffer
		if err := jpeg.Encode(&b, img, &jpeg.Options{Quality: 80}); err != nil {
			return nil, err
		}
		frames[i] = b.Bytes()
	}
	return mjpegAVI(frames, clipW, clipH, clipFPS), nil
}

// mjpegAVI writes a minimal RIFF AVI of one Motion-JPEG video stream:
// hdrl (avih, strl with strh and strf), movi with one 00dc chunk per
// frame, and the idx1 index (every frame a key frame).
func mjpegAVI(frames [][]byte, w, h, fps int) []byte {
	le := binary.LittleEndian
	u32 := func(b *bytes.Buffer, v uint32) { _ = binary.Write(b, le, v) }
	u16 := func(b *bytes.Buffer, v uint16) { _ = binary.Write(b, le, v) }
	maxFrame := 0
	for _, f := range frames {
		maxFrame = max(maxFrame, len(f))
	}
	chunk := func(id string, data []byte) []byte {
		var b bytes.Buffer
		b.WriteString(id)
		u32(&b, uint32(len(data)))
		b.Write(data)
		if len(data)%2 == 1 {
			b.WriteByte(0)
		}
		return b.Bytes()
	}
	list := func(kind string, parts ...[]byte) []byte {
		var body bytes.Buffer
		body.WriteString(kind)
		for _, p := range parts {
			body.Write(p)
		}
		return chunk("LIST", body.Bytes())
	}

	var avih bytes.Buffer
	u32(&avih, uint32(1_000_000/fps)) // microseconds per frame
	u32(&avih, uint32(maxFrame*fps))  // max bytes per second
	u32(&avih, 0)                     // padding granularity
	u32(&avih, 0x10)                  // AVIF_HASINDEX
	u32(&avih, uint32(len(frames)))   // total frames
	u32(&avih, 0)                     // initial frames
	u32(&avih, 1)                     // streams
	u32(&avih, uint32(maxFrame))      // suggested buffer size
	u32(&avih, uint32(w))             // width
	u32(&avih, uint32(h))             // height
	avih.Write(make([]byte, 16))      // reserved

	var strh bytes.Buffer
	strh.WriteString("vids")
	strh.WriteString("MJPG")
	u32(&strh, 0)                   // flags
	u16(&strh, 0)                   // priority
	u16(&strh, 0)                   // language
	u32(&strh, 0)                   // initial frames
	u32(&strh, 1)                   // scale
	u32(&strh, uint32(fps))         // rate: rate/scale = fps
	u32(&strh, 0)                   // start
	u32(&strh, uint32(len(frames))) // length in frames
	u32(&strh, uint32(maxFrame))    // suggested buffer size
	u32(&strh, 0xFFFFFFFF)          // quality: default
	u32(&strh, 0)                   // sample size
	u16(&strh, 0)                   // frame rectangle
	u16(&strh, 0)
	u16(&strh, uint16(w))
	u16(&strh, uint16(h))

	var strf bytes.Buffer // BITMAPINFOHEADER
	u32(&strf, 40)
	u32(&strf, uint32(w))
	u32(&strf, uint32(h))
	u16(&strf, 1)  // planes
	u16(&strf, 24) // bits per pixel
	strf.WriteString("MJPG")
	u32(&strf, uint32(w*h*3))
	u32(&strf, 0)
	u32(&strf, 0)
	u32(&strf, 0)
	u32(&strf, 0)

	hdrl := list("hdrl", chunk("avih", avih.Bytes()),
		list("strl", chunk("strh", strh.Bytes()), chunk("strf", strf.Bytes())))

	// idx1 offsets count from the "movi" four-character code.
	var movi [][]byte
	var idx bytes.Buffer
	off := 4
	for _, f := range frames {
		c := chunk("00dc", f)
		movi = append(movi, c)
		idx.WriteString("00dc")
		u32(&idx, 0x10) // AVIIF_KEYFRAME
		u32(&idx, uint32(off))
		u32(&idx, uint32(len(f)))
		off += len(c)
	}

	var body bytes.Buffer
	body.WriteString("AVI ")
	body.Write(hdrl)
	body.Write(list("movi", movi...))
	body.Write(chunk("idx1", idx.Bytes()))
	return chunk("RIFF", body.Bytes())
}
