// serve_check_metrics_only.go
//
// Workload: SET/HSET/LPUSH writers + GET/HGET/LPOP readers.
// After workload, prompts user to restart server and verifies server can serve
// the recorded keys using GET only (no EXISTS). Values are NOT compared.
// Collects and prints latency metrics (min/avg/max/p50/p90/p99) without any thresholds.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// reduced defaults per request
	addr          = flag.String("addr", "127.0.0.1:6379", "server address")
	writers       = flag.Int("writers", 100, "number of concurrent writer clients")
	writesPer     = flag.Int("writesPer", 1000, "number of writes per writer")
	readers       = flag.Int("readers", 100, "number of concurrent reader clients")
	readsPer      = flag.Int("readsPer", 1000, "number of reads per reader")
	probeAttempts = flag.Int("probeAttempts", 30, "probe attempts when checking server")
	probeInterval = flag.Duration("probeInterval", 2*time.Second, "probe interval")
	persistLimit  = flag.Int("persistLimit", 50000, "max persisted entries to record (keys/fields/values)")

	// NFR sampling limit (keeps sample reservoir size)
	nfrSampleLimit = flag.Int("nfrSampleLimit", 20000, "sample reservoir size per operation (per-op)")
)

// ---------- RESP helpers ----------
func buildRESP(args ...string) []byte {
	var sb strings.Builder
	sb.WriteString("*")
	sb.WriteString(strconv.Itoa(len(args)))
	sb.WriteString("\r\n")
	for _, a := range args {
		sb.WriteString("$")
		sb.WriteString(strconv.Itoa(len(a)))
		sb.WriteString("\r\n")
		sb.WriteString(a)
		sb.WriteString("\r\n")
	}
	return []byte(sb.String())
}

func readRESP(r *bufio.Reader) (string, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return "", err
	}
	switch prefix {
	case '+', '-', ':':
		line, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		return strings.TrimRight(line, "\r\n"), nil
	case '$':
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		n, _ := strconv.Atoi(strings.TrimSpace(lenLine))
		if n == -1 {
			return "", nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", err
		}
		return string(buf[:n]), nil
	case '*':
		line, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		count, _ := strconv.Atoi(strings.TrimSpace(line))
		parts := make([]string, 0, count)
		for i := 0; i < count; i++ {
			p, err := r.ReadByte()
			if err != nil {
				return "", err
			}
			switch p {
			case '$':
				lenLine, err := r.ReadString('\n')
				if err != nil {
					return "", err
				}
				n, _ := strconv.Atoi(strings.TrimSpace(lenLine))
				if n == -1 {
					parts = append(parts, "")
					continue
				}
				buf := make([]byte, n+2)
				if _, err := io.ReadFull(r, buf); err != nil {
					return "", err
				}
				parts = append(parts, string(buf[:n]))
			case '+', '-', ':':
				line, err := r.ReadString('\n')
				if err != nil {
					return "", err
				}
				parts = append(parts, strings.TrimRight(line, "\r\n"))
			default:
				rest, err := r.ReadString('\n')
				if err != nil {
					return "", err
				}
				parts = append(parts, strings.TrimRight(string([]byte{p})+rest, "\r\n"))
			}
		}
		return strings.Join(parts, " | "), nil
	default:
		line, err := r.ReadString('\n')
		if err != nil {
			return "", err
		}
		return strings.TrimRight(string([]byte{prefix})+line, "\r\n"), nil
	}
}

func sendRaw(conn net.Conn, args ...string) error {
	_, err := conn.Write(buildRESP(args...))
	return err
}

func probeServer(addr string, attempts int, interval time.Duration) bool {
	for i := 0; i < attempts; i++ {
		c, err := net.DialTimeout("tcp", addr, 1500*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return true
		}
		time.Sleep(interval)
	}
	return false
}

// ---------- NFR sampling (simple reservoir) ----------
type latencySampler struct {
	mu      sync.Mutex
	samples []int64
	limit   int
}

func newLatencySampler(limit int) *latencySampler {
	return &latencySampler{samples: make([]int64, 0, 1024), limit: limit}
}

func (s *latencySampler) add(ns int64) {
	s.mu.Lock()
	if len(s.samples) < s.limit {
		s.samples = append(s.samples, ns)
	} else {
		i := rand.Intn(len(s.samples))
		s.samples[i] = ns
	}
	s.mu.Unlock()
}

func (s *latencySampler) snapshotSorted() []int64 {
	s.mu.Lock()
	out := make([]int64, len(s.samples))
	copy(out, s.samples)
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func computeStats(samples []int64) (min, avg, max float64, p50, p90, p99 float64) {
	n := len(samples)
	if n == 0 {
		return 0, 0, 0, 0, 0, 0
	}
	var sum int64
	minv := samples[0]
	maxv := samples[0]
	for _, v := range samples {
		sum += v
		if v < minv {
			minv = v
		}
		if v > maxv {
			maxv = v
		}
	}
	avg = float64(sum) / float64(n) / 1e6
	min = float64(minv) / 1e6
	max = float64(maxv) / 1e6

	p := func(pct float64) float64 {
		if n == 0 {
			return 0
		}
		if pct <= 0 {
			return float64(samples[0]) / 1e6
		}
		if pct >= 100 {
			return float64(samples[n-1]) / 1e6
		}
		rank := int(math.Ceil((pct / 100.0) * float64(n)))
		if rank < 1 {
			rank = 1
		}
		if rank > n {
			rank = n
		}
		return float64(samples[rank-1]) / 1e6
	}
	p50 = p(50)
	p90 = p(90)
	p99 = p(99)
	return
}

// applyLPOPObserved (best-effort adjust of recorded persistedList)
func applyLPOPObserved(list, popped string, mu *sync.Mutex, persistedList map[string][]string) {
	if popped == "" {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	arr := persistedList[list]
	if len(arr) == 0 {
		return
	}
	if arr[0] == popped {
		persistedList[list] = arr[1:]
		return
	}
	for i := 0; i < len(arr); i++ {
		if arr[i] == popped {
			persistedList[list] = append(arr[:i], arr[i+1:]...)
			return
		}
	}
}

// ---------- harness ----------
func main() {
	flag.Parse()
	rand.Seed(time.Now().UnixNano())

	fmt.Printf("Writers=%d writesPer=%d Readers=%d readsPer=%d addr=%s\n",
		*writers, *writesPer, *readers, *readsPer, *addr)

	// prompt user to start server
	fmt.Println("ACTION: Start the server now and press ENTER when it's up.")
	console := bufio.NewReader(os.Stdin)
	_, _ = console.ReadString('\n')

	if !probeServer(*addr, *probeAttempts, *probeInterval) {
		fmt.Fprintf(os.Stderr, "Server not reachable at %s after probes. Exiting.\n", *addr)
		return
	}
	fmt.Println("Server reachable. Starting workload.")

	// persisted state (best-effort)
	var persistedMu sync.Mutex
	persistedSET := make(map[string]string)
	persistedHash := make(map[string]map[string]string)
	persistedList := make(map[string][]string)

	var totalWrites uint64
	var totalReads uint64

	// NFR samplers & counters
	setSampler := newLatencySampler(*nfrSampleLimit)
	getSampler := newLatencySampler(*nfrSampleLimit)
	hsetSampler := newLatencySampler(*nfrSampleLimit)
	hgetSampler := newLatencySampler(*nfrSampleLimit)
	lpushSampler := newLatencySampler(*nfrSampleLimit)
	lpopSampler := newLatencySampler(*nfrSampleLimit)

	var setCount uint64
	var getCount uint64
	var hsetCount uint64
	var hgetCount uint64
	var lpushCount uint64
	var lpopCount uint64

	// helpers to record writes (best-effort)
	recordSET := func(k, v string) {
		persistedMu.Lock()
		if len(persistedSET) < *persistLimit {
			persistedSET[k] = v
		}
		persistedMu.Unlock()
	}
	recordHSET := func(h, field, val string) {
		persistedMu.Lock()
		if persistedHash[h] == nil {
			persistedHash[h] = make(map[string]string)
		}
		if len(persistedHash) < *persistLimit || len(persistedHash[h]) < *persistLimit {
			persistedHash[h][field] = val
		}
		persistedMu.Unlock()
	}
	recordLPUSH := func(list, val string) {
		persistedMu.Lock()
		persistedList[list] = append([]string{val}, persistedList[list]...)
		persistedMu.Unlock()
	}

	// spawn writer clients
	var wgW sync.WaitGroup
	for wi := 0; wi < *writers; wi++ {
		wgW.Add(1)
		go func(id int) {
			defer wgW.Done()
			conn, err := net.Dial("tcp", *addr)
			if err != nil {
				fmt.Fprintf(os.Stderr, "writer %d dial error: %v\n", id, err)
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)

			for j := 0; j < *writesPer; j++ {
				opRand := rand.Intn(100)
				if opRand < 40 {
					// SET
					key := fmt.Sprintf("key:set:%d:%d", id, j)
					val := fmt.Sprintf("v-set-%d-%d-%d", id, j, rand.Int63())
					start := time.Now()
					if err := sendRaw(conn, "SET", key, val); err != nil {
						fmt.Fprintf(os.Stderr, "writer SET send error: %v\n", err)
						return
					}
					if _, err := readRESP(r); err != nil {
						fmt.Fprintf(os.Stderr, "writer SET resp error: %v\n", err)
						return
					}
					el := time.Since(start).Nanoseconds()
					setSampler.add(el)
					atomic.AddUint64(&setCount, 1)
					recordSET(key, val)
					atomic.AddUint64(&totalWrites, 1)
				} else if opRand < 70 {
					// HSET
					hk := fmt.Sprintf("key:hash:%d", id)
					field := fmt.Sprintf("f%d", j%100)
					val := fmt.Sprintf("v-hset-%d-%d-%d", id, j, rand.Int63())
					start := time.Now()
					if err := sendRaw(conn, "HSET", hk, field, val); err != nil {
						fmt.Fprintf(os.Stderr, "writer HSET send error: %v\n", err)
						return
					}
					if _, err := readRESP(r); err != nil {
						fmt.Fprintf(os.Stderr, "writer HSET resp error: %v\n", err)
						return
					}
					el := time.Since(start).Nanoseconds()
					hsetSampler.add(el)
					atomic.AddUint64(&hsetCount, 1)
					recordHSET(hk, field, val)
					atomic.AddUint64(&totalWrites, 1)
				} else {
					// LPUSH
					listKey := fmt.Sprintf("key:list:%d", id%50)
					val := fmt.Sprintf("v-lpush-%d-%d-%d", id, j, rand.Int63())
					start := time.Now()
					if err := sendRaw(conn, "LPUSH", listKey, val); err != nil {
						fmt.Fprintf(os.Stderr, "writer LPUSH send error: %v\n", err)
						return
					}
					if _, err := readRESP(r); err != nil {
						fmt.Fprintf(os.Stderr, "writer LPUSH resp error: %v\n", err)
						return
					}
					el := time.Since(start).Nanoseconds()
					lpushSampler.add(el)
					atomic.AddUint64(&lpushCount, 1)
					recordLPUSH(listKey, val)
					atomic.AddUint64(&totalWrites, 1)
				}
			}
		}(wi)
	}

	// spawn reader clients
	var wgR sync.WaitGroup
	for ri := 0; ri < *readers; ri++ {
		wgR.Add(1)
		go func(id int) {
			defer wgR.Done()
			conn, err := net.Dial("tcp", *addr)
			if err != nil {
				fmt.Fprintf(os.Stderr, "reader %d dial error: %v\n", id, err)
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)

			for j := 0; j < *readsPer; j++ {
				opRand := rand.Intn(100)
				if opRand < 45 {
					// GET
					wid := rand.Intn(*writers)
					op := rand.Intn(*writesPer)
					key := fmt.Sprintf("key:set:%d:%d", wid, op)
					start := time.Now()
					_ = sendRaw(conn, "GET", key)
					_, err := readRESP(r)
					if err != nil {
						fmt.Fprintf(os.Stderr, "reader GET resp error: %v\n", err)
						return
					}
					getSampler.add(time.Since(start).Nanoseconds())
					atomic.AddUint64(&getCount, 1)
					atomic.AddUint64(&totalReads, 1)
				} else if opRand < 80 {
					// HGET
					hid := rand.Intn(*writers)
					field := fmt.Sprintf("f%d", rand.Intn(100))
					hk := fmt.Sprintf("key:hash:%d", hid)
					start := time.Now()
					_ = sendRaw(conn, "HGET", hk, field)
					_, err := readRESP(r)
					if err != nil {
						fmt.Fprintf(os.Stderr, "reader HGET resp error: %v\n", err)
						return
					}
					hgetSampler.add(time.Since(start).Nanoseconds())
					atomic.AddUint64(&hgetCount, 1)
					atomic.AddUint64(&totalReads, 1)
				} else {
					// LPOP
					lid := rand.Intn(50)
					listKey := fmt.Sprintf("key:list:%d", lid)
					start := time.Now()
					_ = sendRaw(conn, "LPOP", listKey)
					got, err := readRESP(r)
					if err != nil {
						fmt.Fprintf(os.Stderr, "reader LPOP resp error: %v\n", err)
						return
					}
					lpopSampler.add(time.Since(start).Nanoseconds())
					atomic.AddUint64(&lpopCount, 1)
					if got != "" {
						applyLPOPObserved(listKey, got, &persistedMu, persistedList)
					}
					atomic.AddUint64(&totalReads, 1)
				}
			}
		}(ri)
	}

	start := time.Now()
	wgW.Wait()
	wgR.Wait()
	duration := time.Since(start)
	fmt.Printf("Workload finished: totalWrites=%d totalReads=%d duration=%s\n",
		atomic.LoadUint64(&totalWrites), atomic.LoadUint64(&totalReads), duration)

	// Snapshot persisted state for verification (best-effort)
	persistedMu.Lock()
	setCopy := make(map[string]string, len(persistedSET))
	for k, v := range persistedSET {
		setCopy[k] = v
	}
	hashCopy := make(map[string]map[string]string, len(persistedHash))
	for hk, fields := range persistedHash {
		m := make(map[string]string, len(fields))
		for f, fv := range fields {
			m[f] = fv
		}
		hashCopy[hk] = m
	}
	listCopy := make(map[string][]string, len(persistedList))
	for lk, arr := range persistedList {
		cp := make([]string, len(arr))
		copy(cp, arr)
		listCopy[lk] = cp
	}
	persistedMu.Unlock()

	// Ask user to kill & restart server
	fmt.Println("\n*** ACTION REQUIRED FOR PERSISTENCE CHECK ***")
	fmt.Print("1) KILL/STOP the server now (so persistence file remains). Press ENTER after kill: ")
	_, _ = console.ReadString('\n')
	fmt.Print("2) RESTART the server (same data dir). Press ENTER once server is up: ")
	_, _ = console.ReadString('\n')

	if !probeServer(*addr, *probeAttempts, *probeInterval) {
		fmt.Fprintf(os.Stderr, "Server not reachable after restart probes. Exiting.\n")
		return
	}
	fmt.Println("Server reachable. Starting verification checks (GET-only for SETs).")

	vconn, err := net.Dial("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify dial error: %v\n", err)
		return
	}
	defer vconn.Close()
	vr := bufio.NewReader(vconn)

	// helper retries (used for GET/HGET/LPOP)
	getWithRetry := func(k string) (string, error) {
		const tries = 5
		for t := 0; t < tries; t++ {
			_ = sendRaw(vconn, "GET", k)
			val, err := readRESP(vr)
			if err == nil {
				return val, nil // empty string means nil bulk or empty value
			}
			time.Sleep(150 * time.Millisecond)
		}
		_ = sendRaw(vconn, "GET", k)
		return readRESP(vr)
	}
	hgetWithRetry := func(h, field string) (string, error) {
		const tries = 5
		for t := 0; t < tries; t++ {
			_ = sendRaw(vconn, "HGET", h, field)
			val, err := readRESP(vr)
			if err == nil {
				return val, nil
			}
			time.Sleep(150 * time.Millisecond)
		}
		_ = sendRaw(vconn, "HGET", h, field)
		return readRESP(vr)
	}
	lpopWithRetry := func(list string) (string, error) {
		const tries = 5
		for t := 0; t < tries; t++ {
			_ = sendRaw(vconn, "LPOP", list)
			val, err := readRESP(vr)
			if err == nil {
				return val, nil
			}
			time.Sleep(150 * time.Millisecond)
		}
		_ = sendRaw(vconn, "LPOP", list)
		return readRESP(vr)
	}

	// ---------- SET verification: GET-only ----------
	missing := 0
	errors := 0
	fmt.Printf("Verifying serve for %d SET keys via GET...\n", len(setCopy))
	for k := range setCopy {
		val, err := getWithRetry(k)
		if err != nil {
			fmt.Printf("GET %s -> error: %v\n", k, err)
			errors++
			continue
		}
		if val == "" {
			// missing (nil bulk or empty)
			missing++
		}
	}
	fmt.Printf("SET verify: missing=%d errors=%d total=%d\n", missing, errors, len(setCopy))

	// verification: HSET fields -> ensure HGET responds
	errors = 0
	fmt.Printf("Verifying serve for hash fields across %d hash keys...\n", len(hashCopy))
	for hk, fields := range hashCopy {
		for field := range fields {
			if _, err := hgetWithRetry(hk, field); err != nil {
				fmt.Printf("HGET %s %s -> error: %v\n", hk, field, err)
				errors++
			}
		}
	}
	fmt.Printf("HSET verify: errors=%d\n", errors)

	// verification: lists -> LPOP should respond (we'll consume server-side list)
	errors = 0
	fmt.Printf("Verifying serve for %d lists via destructive LPOP...\n", len(listCopy))
	for lk := range listCopy {
		// try a few times to pop (we only check server responds)
		for i := 0; i < 3; i++ {
			if _, err := lpopWithRetry(lk); err != nil {
				fmt.Printf("LPOP %s -> error: %v\n", lk, err)
				errors++
				break
			}
		}
	}
	fmt.Printf("LPOP verify: errors=%d\n", errors)

	// NFR metrics: gather and print (no threshold comparison)
	fmt.Println("\n====== METRICS ======")
	setSamples := setSampler.snapshotSorted()
	getSamples := getSampler.snapshotSorted()
	hsetSamples := hsetSampler.snapshotSorted()
	hgetSamples := hgetSampler.snapshotSorted()
	lpushSamples := lpushSampler.snapshotSorted()
	lpopSamples := lpopSampler.snapshotSorted()

	setMin, setAvg, setMax, setP50, setP90, setP99 := computeStats(setSamples)
	getMin, getAvg, getMax, getP50, getP90, getP99 := computeStats(getSamples)
	hsetMin, hsetAvg, hsetMax, hsetP50, hsetP90, hsetP99 := computeStats(hsetSamples)
	hgetMin, hgetAvg, hgetMax, hgetP50, hgetP90, hgetP99 := computeStats(hgetSamples)
	lpushMin, lpushAvg, lpushMax, lpushP50, lpushP90, lpushP99 := computeStats(lpushSamples)
	lpopMin, lpopAvg, lpopMax, lpopP50, lpopP90, lpopP99 := computeStats(lpopSamples)

	totalOps := atomic.LoadUint64(&totalWrites) + atomic.LoadUint64(&totalReads)
	opsPerSec := float64(totalOps) / duration.Seconds()

	printOp := func(name string, count uint64, min, avg, max, p50, p90, p99 float64, samples int) {
		fmt.Printf("%s: count=%d samples=%d min=%.3fms avg=%.3fms max=%.3fms p50=%.3fms p90=%.3fms p99=%.3fms\n",
			name, count, samples, min, avg, max, p50, p90, p99)
	}

	printOp("SET", atomic.LoadUint64(&setCount), setMin, setAvg, setMax, setP50, setP90, setP99, len(setSamples))
	printOp("GET", atomic.LoadUint64(&getCount), getMin, getAvg, getMax, getP50, getP90, getP99, len(getSamples))
	printOp("HSET", atomic.LoadUint64(&hsetCount), hsetMin, hsetAvg, hsetMax, hsetP50, hsetP90, hsetP99, len(hsetSamples))
	printOp("HGET", atomic.LoadUint64(&hgetCount), hgetMin, hgetAvg, hgetMax, hgetP50, hgetP90, hgetP99, len(hgetSamples))
	printOp("LPUSH", atomic.LoadUint64(&lpushCount), lpushMin, lpushAvg, lpushMax, lpushP50, lpushP90, lpushP99, len(lpushSamples))
	printOp("LPOP", atomic.LoadUint64(&lpopCount), lpopMin, lpopAvg, lpopMax, lpopP50, lpopP90, lpopP99, len(lpopSamples))

	fmt.Printf("TOTAL OPS: %d  OPS/sec: %.1f\n", totalOps, opsPerSec)
	fmt.Println("Done.")
}
