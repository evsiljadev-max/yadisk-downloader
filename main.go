package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const apiBase = "https://cloud-api.yandex.net/v1/disk/public/resources"

type Resource struct {
	Type     string `json:"type"`
	Name     string `json:"name"`
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	Embedded struct {
		Items []Resource `json:"items"`
		Total int        `json:"total"`
	} `json:"_embedded"`
}

type downloadLink struct {
	Href string `json:"href"`
}

type fileItem struct {
	path string
	rel  string
	size int64
}

var client = &http.Client{Timeout: 0}

func main() {
	var publicURL, outDir string

	args := os.Args[1:]
	if len(args) >= 1 {
		publicURL = args[0]
	}
	if len(args) >= 2 {
		outDir = args[1]
	}

	reader := bufio.NewReader(os.Stdin)
	if publicURL == "" {
		fmt.Print("Paste a public Yandex Disk link: ")
		publicURL, _ = reader.ReadString('\n')
		publicURL = strings.TrimSpace(publicURL)
	}
	if publicURL == "" {
		fatal(errors.New("empty link"))
	}
	if outDir == "" {
		outDir = "downloads"
	}

	fmt.Println("Fetching file list...")
	files, err := listFiles(publicURL)
	if err != nil {
		fatal(err)
	}
	if len(files) == 0 {
		fatal(errors.New("no files found at this link (check that it is public)"))
	}

	var total int64
	for _, f := range files {
		total += f.size
	}
	fmt.Printf("Files found: %d, total size: %s\n", len(files), humanSize(total))
	fmt.Printf("Saving to: %s\n", absPath(outDir))

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		fatal(err)
	}
	if err := checkDiskSpace(outDir, files); err != nil {
		fatal(err)
	}

	if err := downloadAll(publicURL, files, outDir); err != nil {
		fatal(err)
	}
	fmt.Println("Done, all files downloaded.")
}

func listFiles(publicURL string) ([]fileItem, error) {
	var files []fileItem
	var walk func(apiPath, rel string) error
	walk = func(apiPath, rel string) error {
		offset := 0
		for {
			q := url.Values{}
			q.Set("public_key", publicURL)
			if apiPath != "" {
				q.Set("path", apiPath)
			}
			q.Set("limit", "1000")
			q.Set("offset", fmt.Sprint(offset))
			q.Set("fields", "_embedded.items.name,_embedded.items.path,_embedded.items.type,_embedded.items.size,_embedded.total")

			var res Resource
			if err := getJSON(apiBase+"?"+q.Encode(), &res); err != nil {
				return err
			}
			for _, item := range res.Embedded.Items {
				itemRel := filepath.Join(rel, sanitize(item.Name))
				if item.Type == "dir" {
					if err := walk(item.Path, itemRel); err != nil {
						return err
					}
				} else {
					files = append(files, fileItem{path: item.Path, rel: itemRel, size: item.Size})
				}
			}
			offset += len(res.Embedded.Items)
			if len(res.Embedded.Items) == 0 || offset >= res.Embedded.Total {
				break
			}
		}
		return nil
	}
	if err := walk("", ""); err != nil {
		return nil, err
	}
	return files, nil
}

// checkDiskSpace verifies the target filesystem has room for everything
// still left to download (finished files and .part fragments are subtracted).
func checkDiskSpace(outDir string, files []fileItem) error {
	var needed int64
	for _, f := range files {
		remaining := f.size
		localPath := filepath.Join(outDir, f.rel)
		if skipExisting(localPath, f.size) {
			continue
		}
		if st, err := os.Stat(localPath + ".part"); err == nil && st.Size() < remaining {
			remaining -= st.Size()
		}
		needed += remaining
	}

	free, err := diskFree(outDir)
	if err != nil {
		fmt.Printf("Warning: could not check free disk space: %v\n", err)
		return nil
	}
	if needed > free {
		return fmt.Errorf("not enough disk space: need %s, available %s (free up %s or choose another directory)",
			humanSize(needed), humanSize(free), humanSize(needed-free))
	}
	fmt.Printf("Disk space OK: need %s, available %s\n", humanSize(needed), humanSize(free))
	return nil
}

func diskFree(path string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

func downloadAll(publicURL string, files []fileItem, outDir string) error {
	workers := 4
	if runtime.NumCPU() < workers {
		workers = runtime.NumCPU()
	}
	if workers < 1 {
		workers = 1
	}

	var downloaded int64
	var doneCount int32
	var errOnce sync.Once
	var firstErr error

	jobs := make(chan fileItem)
	var wg sync.WaitGroup

	setErr := func(err error) {
		errOnce.Do(func() { firstErr = err })
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range jobs {
				if firstErr != nil {
					continue
				}
				localPath := filepath.Join(outDir, f.rel)
				if skipExisting(localPath, f.size) {
					atomic.AddInt64(&downloaded, f.size)
					n := atomic.AddInt32(&doneCount, 1)
					fmt.Printf("[%d/%d] skipped (already downloaded): %s\n", n, len(files), f.rel)
					continue
				}
				if err := downloadOne(publicURL, f, localPath, &downloaded); err != nil {
					setErr(fmt.Errorf("%s: %w", f.rel, err))
					continue
				}
				n := atomic.AddInt32(&doneCount, 1)
				fmt.Printf("[%d/%d] %s\n", n, len(files), f.rel)
			}
		}()
	}

	stop := make(chan struct{})
	var totalSize int64
	for _, f := range files {
		totalSize += f.size
	}
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		var prev int64
		prevTime := time.Now()
		for {
			select {
			case <-stop:
				return
			case now := <-ticker.C:
				cur := atomic.LoadInt64(&downloaded)
				speed := float64(cur-prev) / now.Sub(prevTime).Seconds()
				prev, prevTime = cur, now
				if totalSize > 0 {
					fmt.Printf("... %s / %s (%.1f%%), %s/s\n",
						humanSize(cur), humanSize(totalSize),
						float64(cur)/float64(totalSize)*100, humanSize(int64(speed)))
				}
			}
		}
	}()

	for _, f := range files {
		jobs <- f
	}
	close(jobs)
	wg.Wait()
	close(stop)

	return firstErr
}

func downloadOne(publicURL string, f fileItem, localPath string, downloaded *int64) error {
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return err
	}
	tmp := localPath + ".part"

	if st, err := os.Stat(tmp); err == nil && st.Size() > 0 && (f.size <= 0 || st.Size() <= f.size) {
		atomic.AddInt64(downloaded, st.Size())
	}

	q := url.Values{}
	q.Set("public_key", publicURL)
	q.Set("path", f.path)
	linkURL := apiBase + "/download?" + q.Encode()

	const maxAttempts = 6
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			wait := time.Duration(attempt) * 5 * time.Second
			fmt.Printf("    retry %d/%d in %s: %s\n", attempt, maxAttempts, wait, f.rel)
			time.Sleep(wait)
		}

		var link downloadLink
		if err := getJSON(linkURL, &link); err != nil {
			lastErr = err
			continue
		}
		if link.Href == "" {
			return errors.New("API returned no download link")
		}

		err := downloadRange(link.Href, tmp, f.size, downloaded)
		if err == nil {
			return os.Rename(tmp, localPath)
		}
		lastErr = err
	}
	return fmt.Errorf("failed after %d attempts: %w", maxAttempts, lastErr)
}

func downloadRange(href, tmp string, wantSize int64, downloaded *int64) error {
	var have int64
	if st, err := os.Stat(tmp); err == nil {
		have = st.Size()
	}

	if wantSize > 0 && have == wantSize {
		return nil
	}

	if wantSize > 0 && have > wantSize {
		have = 0
	}

	req, err := http.NewRequest(http.MethodGet, href, nil)
	if err != nil {
		return err
	}
	if have > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", have))
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusPartialContent:
	case http.StatusOK:
		have = 0
	case http.StatusRequestedRangeNotSatisfiable:
		if wantSize > 0 && have == wantSize {
			return nil
		}
		return fmt.Errorf("HTTP %s while resuming from offset %d", resp.Status, have)
	default:
		return fmt.Errorf("HTTP %s", resp.Status)
	}

	flag := os.O_CREATE | os.O_WRONLY
	if have > 0 {
		flag |= os.O_APPEND
	} else {
		flag |= os.O_TRUNC
	}
	out, err := os.OpenFile(tmp, flag, 0o644)
	if err != nil {
		return err
	}

	counter := &countWriter{w: out, total: downloaded}
	_, copyErr := io.Copy(counter, resp.Body)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func getJSON(rawURL string, v any) error {
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet, rawURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "yadisk-downloader/1.0")

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
		} else {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if readErr != nil {
					return readErr
				}
				return json.Unmarshal(body, v)
			}
			lastErr = fmt.Errorf("API returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
				return lastErr
			}
		}
		time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
	}
	return lastErr
}

func skipExisting(path string, size int64) bool {
	st, err := os.Stat(path)
	return err == nil && size > 0 && st.Size() == size
}

type countWriter struct {
	w     io.Writer
	total *int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	atomic.AddInt64(c.total, int64(n))
	return n, err
}

func sanitize(name string) string {
	r := strings.NewReplacer("\\", "_", "/", "_", ":", "_", "*", "_", "?", "_", "\"", "_", "<", "_", ">", "_", "|", "_")
	name = r.Replace(name)
	return strings.TrimSpace(name)
}

func humanSize(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}

func absPath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	return abs
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "Error:", err)
	os.Exit(1)
}
