// Command experiment runs isolated, real-container RaftKV trials.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	selected := flag.String("scenarios", "all", "all or comma-separated E01 through E17")
	repeat := flag.Int("repeat", 20, "repetitions per forced leader/recovery scenario and E17 cluster size")
	networkRepeat := flag.Int("network-repeat", 3, "repetitions per network/timing setting")
	networkMS := flag.Int("network-ms", 10000, "observation window for E14–E16")
	variants := flag.String("variants", "", "optional comma-separated variant filter such as d200,p25,e160")
	trialTimeout := flag.Duration("trial-timeout", 70*time.Second, "outer timeout per trial, including Docker commands")
	parallel := flag.Int("parallel", 4, "number of independent clusters tested concurrently")
	out := flag.String("out", "experiments/raw", "directory for campaign configuration and raw results")
	image := flag.String("image", "raftkv:study", "existing image built from this checkout")
	flag.Parse()
	if *repeat < 1 || *networkRepeat < 1 || *parallel < 1 || *parallel > 8 || *networkMS < 1000 || *trialTimeout <= 0 {
		return errors.New("use positive repeat counts and timeout, parallel 1–8 and network-ms >= 1000")
	}
	plans, err := matrix(*selected, *repeat, *networkRepeat, *networkMS)
	if err != nil {
		return err
	}
	if *variants != "" {
		allowed := strings.Split(*variants, ",")
		keep := plans[:0]
		for _, p := range plans {
			for _, label := range allowed {
				if p.Variant == label {
					keep = append(keep, p)
					break
				}
			}
		}
		plans = keep
		if len(plans) == 0 {
			return errors.New("no variants match the selected scenarios")
		}
	}
	check, cancelCheck := context.WithTimeout(ctx, 10*time.Second)
	defer cancelCheck()
	engine, err := docker(check, "info", "--format",
		`{"version":{{json .ServerVersion}},"os":{{json .OperatingSystem}},"architecture":{{json .Architecture}},"cpus":{{json .NCPU}},"memoryBytes":{{json .MemTotal}},"storage":{{json .Driver}}}`)
	if err != nil {
		return err
	}
	imageID, err := docker(check, "image", "inspect", "--format", "{{.Id}}", *image)
	if err != nil {
		return err
	}
	campaign := "raftkv-study-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	output := filepath.Join(*out, campaign)
	if err := os.MkdirAll(filepath.Join(output, "configs"), 0700); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(output, "campaign.json"), struct {
		StartedUTC    time.Time       `json:"startedUtc"`
		Engine        json.RawMessage `json:"dockerEngine"`
		Image         string          `json:"image"`
		ImageID       string          `json:"imageId"`
		Parallel      int             `json:"parallel"`
		SampleEveryMS int64           `json:"sampleEveryMs"`
		ProbeEveryMS  int64           `json:"probeEveryMs"`
		TrialBudgetMS int64           `json:"trialBudgetMs"`
		Seed          *int            `json:"randomSeed"`
		Plans         []plan          `json:"plans"`
	}{time.Now().UTC(), engine, *image, strings.TrimSpace(string(imageID)), *parallel,
		sampleInterval.Milliseconds(), probeInterval.Milliseconds(), trialTimeout.Milliseconds(), nil, plans}); err != nil {
		return err
	}
	for i := 1; i <= 5; i++ {
		if _, err := docker(ctx, "volume", "create", "--label", "raftkv.study="+campaign, fmt.Sprintf("%s-node-%d", campaign, i)); err != nil {
			return err
		}
	}
	log.Printf("campaign %s: %d trials, workers=%d, output=%s", campaign, len(plans), *parallel, output)
	jobs := make(chan plan)
	var workers sync.WaitGroup
	var completed, failures atomic.Int32
	for i := 0; i < *parallel; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for p := range jobs {
				r := runTrial(ctx, p, campaign, *image, output, *trialTimeout)
				if err := writeJSON(filepath.Join(output, r.RunID+".json"), r); err != nil {
					r.Error = strings.TrimSpace(r.Error + "\n" + err.Error())
				}
				if r.Error != "" {
					failures.Add(1)
				}
				size := completed.Add(1)
				if size%5 == 0 || size == int32(len(plans)) || r.Error != "" {
					log.Printf("%d/%d %s %s", size, len(plans), r.RunID, r.Error)
				}
			}
		}()
	}
send:
	for _, p := range plans {
		select {
		case <-ctx.Done():
			break send
		case jobs <- p:
		}
	}
	close(jobs)
	workers.Wait()
	log.Printf("recorded %d trials, failures=%d, retained volumes tagged raftkv.study=%s", completed.Load(), failures.Load(), campaign)
	if failures.Load() > 0 {
		return fmt.Errorf("%d trials reported a failure; inspect their raw records", failures.Load())
	}
	return ctx.Err()
}

func runTrial(parent context.Context, p plan, campaign, image, output string, budget time.Duration) result {
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	name := fmt.Sprintf("%s-%s-n%d-%s-%02d", campaign, strings.ToLower(p.Scenario), p.Size, p.Variant, p.Repeat)
	t := &trial{start: time.Now(), result: result{Plan: p, RunID: name, StartUTC: time.Now().UTC()}}
	path, cfg, err := writeConfig(output, p, name)
	if err != nil {
		t.result.Error = err.Error()
		return t.result
	}
	t.result.Config = cfg
	c := &cluster{campaign: campaign, name: name, image: image, config: path}
	for i := 1; i <= p.Size; i++ {
		c.nodes = append(c.nodes, fmt.Sprintf("node-%d", i))
	}
	t.c = c
	if err = c.deploy(ctx); err == nil {
		stopMonitor := t.monitor(ctx)
		err = t.execute(ctx)
		stopMonitor()
	}
	var last checkpoint
	if len(t.result.Checkpoints) > 0 && t.result.Checkpoints[len(t.result.Checkpoints)-1].Name == "final" {
		last = t.result.Checkpoints[len(t.result.Checkpoints)-1]
	}
	t.verify(last)
	if err := errors.Join(err, c.close()); err != nil {
		t.result.Error = err.Error()
	}
	return t.result
}

func writeJSON(path string, value any) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(f).Encode(value)
	return errors.Join(encodeErr, f.Close())
}

func matrix(selected string, repeat, networkRepeat, networkMS int) ([]plan, error) {
	enabled := map[string]bool{}
	if selected != "all" {
		for _, id := range strings.Split(selected, ",") {
			i, err := strconv.Atoi(strings.TrimPrefix(id, "E"))
			if err != nil || i < 1 || i > 17 || id != fmt.Sprintf("E%02d", i) {
				return nil, fmt.Errorf("unknown scenario %q", id)
			}
			enabled[id] = true
		}
	}
	var plans []plan
	add := func(p plan) {
		if selected == "all" || enabled[p.Scenario] {
			if p.ElectionMin == 0 {
				p.ElectionMin, p.ElectionMax = 350, 700
			}
			p.NetworkMS = networkMS
			plans = append(plans, p)
		}
	}
	for i := 1; i <= 13; i++ {
		rounds, size := repeat, 5
		if i <= 4 {
			size = 3
		}
		switch i {
		case 1, 2, 6, 8, 9:
			rounds = 3
		}
		for j := 1; j <= rounds; j++ {
			add(plan{Scenario: fmt.Sprintf("E%02d", i), Variant: "default", Size: size, Repeat: j})
		}
	}
	for j := 1; j <= networkRepeat; j++ {
		for _, delay := range []int{0, 50, 100, 200, 400} {
			add(plan{Scenario: "E14", Variant: fmt.Sprintf("d%d", delay), Size: 5, Repeat: j, DelayMS: delay})
		}
		for _, loss := range []int{0, 5, 10, 25, 50} {
			add(plan{Scenario: "E15", Variant: fmt.Sprintf("p%d", loss), Size: 5, Repeat: j, Loss: float64(loss) / 100})
		}
		for _, timing := range [][2]int{{160, 320}, {350, 700}, {800, 1600}} {
			add(plan{Scenario: "E16", Variant: fmt.Sprintf("e%d", timing[0]), Size: 5, Repeat: j, DelayMS: 100, Loss: .10,
				ElectionMin: timing[0], ElectionMax: timing[1]})
		}
	}
	for j := 1; j <= repeat; j++ {
		for _, size := range []int{3, 5} {
			add(plan{Scenario: "E17", Variant: "default", Size: size, Repeat: j})
		}
	}
	return plans, nil
}
