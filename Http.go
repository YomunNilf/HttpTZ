package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type LinkStatus string

const (
	StatusAvailable    LinkStatus = "available"
	StatusNotAvailable LinkStatus = "not available"
)

type LinkSet struct {
	ID     int               `json:"links_num"`
	Links  []string          `json:"links"`
	Status map[string]string `json:"status"`
}

type Storage struct {
	mu        sync.RWMutex
	nextID    int
	linkSets  map[int]*LinkSet
	stateFile string
}

type storageState struct {
	NextID   int              `json:"next_id"`
	LinkSets map[int]*LinkSet `json:"link_sets"`
}

func NewStorage(stateFile string) *Storage {
	s := &Storage{
		nextID:    1,
		linkSets:  make(map[int]*LinkSet),
		stateFile: stateFile,
	}
	_ = s.load()
	return s
}

func (s *Storage) save() error {
	s.mu.RLock()
	state := storageState{
		NextID:   s.nextID,
		LinkSets: s.linkSets,
	}
	s.mu.RUnlock()
	return s.saveState(state)
}

func (s *Storage) load() error {
	f, err := os.Open(s.stateFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	var state storageState
	if err := json.NewDecoder(f).Decode(&state); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID = state.NextID
	if s.nextID == 0 {
		s.nextID = 1
	}
	if state.LinkSets == nil {
		state.LinkSets = make(map[int]*LinkSet)
	}
	s.linkSets = state.LinkSets
	return nil
}

func (s *Storage) addLinkSet(links []string, statuses map[string]string) int {
	s.mu.Lock()
	id := s.nextID
	s.nextID++
	s.linkSets[id] = &LinkSet{
		ID:     id,
		Links:  links,
		Status: statuses,
	}

	state := storageState{
		NextID:   s.nextID,
		LinkSets: s.linkSets,
	}
	s.mu.Unlock()

	s.saveState(state)
	return id
}

func (s *Storage) saveState(state storageState) error {
	f, err := os.Create(s.stateFile)
	if err != nil {
		log.Printf("Error creating state file: %v", err)
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(&state); err != nil {
		log.Printf("Error encoding state: %v", err)
		return err
	}
	return nil
}

func (s *Storage) getLinkSet(id int) (*LinkSet, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ls, ok := s.linkSets[id]
	return ls, ok
}

type linksRequest struct {
	Links []string `json:"links"`
}

type linksResponse struct {
	Links    map[string]string `json:"links"`
	LinksNum int               `json:"links_num"`
}

type linksListRequest struct {
	LinksList []int `json:"links_list"`
}

func validateURL(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("empty url")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if u.Scheme == "" {
		u.Scheme = "http"
	}
	if u.Host == "" {
		u2, err := url.Parse("http://" + raw)
		if err != nil {
			return "", err
		}
		if u2.Host == "" {
			return "", errors.New("missing host")
		}
		u = u2
	}
	return u.String(), nil
}

func checkLink(ctx context.Context, raw string) LinkStatus {
	uStr, err := validateURL(raw)
	if err != nil {
		log.Printf("validateURL failed for %s: %v", raw, err)
		return StatusNotAvailable
	}
	u, err := url.Parse(uStr)
	if err != nil {
		log.Printf("url.Parse failed for %s: %v", uStr, err)
		return StatusNotAvailable
	}
	host := u.Host
	if host == "" {
		log.Printf("empty host for %s", raw)
		return StatusNotAvailable
	}
	if _, _, err := net.SplitHostPort(host); err != nil {

		host = net.JoinHostPort(host, "80")
	}

	d := net.Dialer{Timeout: 5 * time.Second}

	conn, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		log.Printf("DialContext failed for %s (%s): %v", raw, host, err)
		return StatusNotAvailable
	}
	_ = conn.Close()
	log.Printf("Successfully connected to %s (%s)", raw, host)
	return StatusAvailable
}

func handleLinks(storage *Storage) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		log.Printf("Received %s request to /links", r.Method)
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req linksRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Printf("Error decoding request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		log.Printf("Processing %d links: %v", len(req.Links), req.Links)
		if len(req.Links) == 0 {
			http.Error(w, "links is empty", http.StatusBadRequest)
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		statuses := make(map[string]string, len(req.Links))
		var wg sync.WaitGroup
		mu := sync.Mutex{}

		for _, l := range req.Links {
			link := l
			wg.Add(1)
			go func() {
				defer wg.Done()
				log.Printf("Checking link: %s", link)
				status := checkLink(ctx, link)
				log.Printf("Link %s status: %s", link, status)
				mu.Lock()
				statuses[link] = string(status)
				mu.Unlock()
			}()
		}
		log.Println("Waiting for all link checks to complete...")
		wg.Wait()
		log.Println("All checks completed")
		log.Printf("Statuses map: %v", statuses)

		log.Println("Calling storage.addLinkSet...")
		id := storage.addLinkSet(req.Links, statuses)
		log.Printf("Got links_num: %d", id)

		resp := linksResponse{
			Links:    statuses,
			LinksNum: id,
		}

		log.Printf("Preparing response with links_num: %d, statuses: %v", id, statuses)

		jsonData, err := json.Marshal(resp)
		if err != nil {
			log.Printf("Error marshaling response: %v", err)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(jsonData)))
		log.Printf("Writing %d bytes to response", len(jsonData))

		n, err := w.Write(jsonData)
		if err != nil {
			log.Printf("Error writing response: %v (wrote %d bytes)", err, n)
			return
		}
		log.Printf("Response sent successfully: %d bytes written", n)

		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
			log.Println("Response flushed")
		}
	}
}

func generatePDFReport(linkSets []*LinkSet) ([]byte, error) {
	var lines []string
	for _, ls := range linkSets {
		lines = append(lines, fmt.Sprintf("Set #%d:", ls.ID))
		for _, l := range ls.Links {
			status := ls.Status[l]
			lines = append(lines, fmt.Sprintf("  %s - %s", l, status))
		}
		lines = append(lines, "")
	}
	if len(lines) == 0 {
		lines = append(lines, "No data for requested links_list.")
	}
	text := ""
	for i, l := range lines {
		if i > 0 {
			text += "\\n"
		}
		text += l
	}

	content := fmt.Sprintf("BT /F1 12 Tf 50 750 Td (%s) Tj ET", escapePDFText(text))

	var b []byte
	w := func(s string) { b = append(b, []byte(s)...) }

	w("%PDF-1.4\n")
	xref := []int{}
	offset := func() int { return len(b) }

	xref = append(xref, offset())
	w("1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n")

	xref = append(xref, offset())
	w("2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n")

	xref = append(xref, offset())
	w("3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>\nendobj\n")

	xref = append(xref, offset())
	w("4 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n")

	xref = append(xref, offset())
	w(fmt.Sprintf("5 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n", len(content), content))

	xrefStart := len(b)
	w("xref\n0 6\n")
	w("0000000000 65535 f \n")
	for _, off := range xref {
		w(fmt.Sprintf("%010d 00000 n \n", off))
	}
	w("trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n")
	w(fmt.Sprintf("%d\n%%%%EOF\n", xrefStart))

	return b, nil
}

func escapePDFText(s string) string {
	out := ""
	for _, r := range s {
		switch r {
		case '(', ')', '\\':
			out += "\\" + string(r)
		default:
			out += string(r)
		}
	}
	return out
}

func handleReport(storage *Storage) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req linksListRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if len(req.LinksList) == 0 {
			http.Error(w, "links_list is empty", http.StatusBadRequest)
			return
		}

		var list []*LinkSet
		for _, id := range req.LinksList {
			if ls, ok := storage.getLinkSet(id); ok {
				list = append(list, ls)
			}
		}

		pdf, err := generatePDFReport(list)
		if err != nil {
			http.Error(w, "failed to generate report", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/pdf")
		w.Header().Set("Content-Disposition", "attachment; filename=\"report.pdf\"")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(pdf); err != nil {
			log.Println("write pdf:", err)
		}
	}
}

func main() {
	log.SetOutput(os.Stdout)
	storage := NewStorage("state.json")

	mux := http.NewServeMux()
	mux.Handle("/links", handleLinks(storage))
	mux.Handle("/links/report", handleReport(storage))

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	idleConnsClosed := make(chan struct{})
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt, syscall.SIGTERM)
		<-c
		log.Println("shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("server shutdown: %v\n", err)
		}
		close(idleConnsClosed)
	}()

	log.Println("listening on :8080")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("ListenAndServe: %v", err)
	}

	<-idleConnsClosed
	log.Println("server stopped")
}
