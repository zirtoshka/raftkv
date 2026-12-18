package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

func docker(ctx context.Context, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, "docker", args...)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		return out, fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

type cluster struct {
	campaign, name, image, config string
	nodes                         []string
	gateway                       string
	urls                          map[string]string
	created                       []string
	network                       bool
	client                        *http.Client
}

func (c *cluster) container(id string) string { return c.name + "-" + id }

func (c *cluster) deploy(ctx context.Context) error {
	label := "raftkv.study=" + c.campaign
	if _, err := docker(ctx, "network", "create", "--label", label, c.name); err != nil {
		return err
	}
	c.network = true
	configMount := "type=bind,src=" + c.config + ",dst=/cluster.json,readonly"
	args := []string{"run", "--rm", "-e", "RAFTKV_RUN=" + c.name, "--label", label, "--entrypoint", "/bin/sh", "--mount", configMount}
	for _, id := range c.nodes {
		args = append(args, "-v", c.campaign+"-"+id+":/data/"+id)
	}
	args = append(args, c.image, "-ec", `for node do /usr/local/bin/raftkv-node -config /cluster.json -id "$node" -data-dir "/data/$node/$RAFTKV_RUN" -init; done`, "--")
	args = append(args, c.nodes...)
	if _, err := docker(ctx, args...); err != nil {
		return err
	}
	var workers sync.WaitGroup
	errs := make(chan error, len(c.nodes)+1)
	for _, id := range append(append([]string{}, c.nodes...), "gateway") {
		name := c.container(id)
		c.created = append(c.created, name)
		args := []string{"run", "-d", "--name", name, "--label", label, "--network", c.name, "--network-alias", id,
			"--publish", "127.0.0.1::8080", "--mount", configMount}
		if id == "gateway" {
			args = append(args, "--entrypoint", "/usr/local/bin/raftkv-gateway", c.image,
				"-config", "/cluster.json", "-demo", "-timeout", "950ms", "-attempt-timeout", "425ms")
		} else {
			args = append(args, "-v", c.campaign+"-"+id+":/data", c.image,
				"-config", "/cluster.json", "-id", id, "-data-dir", "/data/"+c.name, "-demo")
		}
		workers.Add(1)
		go func(args []string) {
			defer workers.Done()
			_, err := docker(ctx, args...)
			errs <- err
		}(args)
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	c.urls = make(map[string]string, len(c.created))
	if err := c.refreshPorts(ctx, c.created); err != nil {
		return err
	}
	c.gateway = c.urls["gateway"]
	c.client = &http.Client{Transport: &http.Transport{IdleConnTimeout: 3 * time.Second}}
	return nil
}

func (c *cluster) refreshPorts(ctx context.Context, names []string) error {
	data, err := docker(ctx, append([]string{"inspect"}, names...)...)
	if err != nil {
		return err
	}
	var containers []struct {
		Name            string
		NetworkSettings struct {
			Ports map[string][]struct{ HostPort string }
		}
	}
	if err := json.Unmarshal(data, &containers); err != nil {
		return err
	}
	for _, item := range containers {
		ports := item.NetworkSettings.Ports["8080/tcp"]
		if len(ports) != 1 {
			return fmt.Errorf("missing published port for %s", item.Name)
		}
		id := strings.TrimPrefix(item.Name, "/"+c.name+"-")
		c.urls[id] = "http://127.0.0.1:" + ports[0].HostPort
	}
	return nil
}

func (c *cluster) close() error {
	if c.client != nil {
		c.client.CloseIdleConnections()
	}
	var errs []error
	if len(c.created) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		_, err := docker(ctx, append([]string{"rm", "-f"}, c.created...)...)
		cancel()
		errs = append(errs, err)
	}
	if c.network {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		_, err := docker(ctx, "network", "rm", c.name)
		cancel()
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *cluster) action(ctx context.Context, command string, ids ...string) error {
	names := make([]string, 0, len(ids)+2)
	names = append(names, command)
	if command == "stop" {
		names = append(names, "--timeout", "6")
	}
	for _, id := range ids {
		names = append(names, c.container(id))
	}
	if _, err := docker(ctx, names...); err != nil {
		return err
	}
	if command == "start" {
		// Docker may assign a different ephemeral host port on restart.
		return c.refreshPorts(ctx, names[1:])
	}
	return nil
}

func (c *cluster) request(ctx context.Context, method, base, path, id string, body any) (int, []byte, error) {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	if id != "" {
		req.Header.Set("X-Request-ID", id)
	}
	if data != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	data, err = io.ReadAll(io.LimitReader(res.Body, 4<<20))
	return res.StatusCode, data, err
}

func (c *cluster) read(ctx context.Context, base, path string, dest any) error {
	ctx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	code, body, err := c.request(ctx, http.MethodGet, base, path, "", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("HTTP %d on %s", code, path)
	}
	return json.Unmarshal(body, dest)
}

func writeConfig(out string, plan plan, name string) (string, json.RawMessage, error) {
	path := "configs/docker-" + strconv.Itoa(plan.Size) + ".json"
	base, err := os.ReadFile(path)
	if err != nil {
		return "", nil, err
	}
	var cfg map[string]any
	if err := json.Unmarshal(base, &cfg); err != nil {
		return "", nil, err
	}
	cfg["cluster_id"] = name
	timing := cfg["timing"].(map[string]any)
	timing["election_timeout_min"] = fmt.Sprintf("%dms", plan.ElectionMin)
	timing["election_timeout_max"] = fmt.Sprintf("%dms", plan.ElectionMax)
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return "", nil, err
	}
	path, err = filepath.Abs(filepath.Join(out, "configs", name+".json"))
	if err == nil {
		err = os.WriteFile(path, append(data, '\n'), 0600)
	}
	return path, data, err
}
