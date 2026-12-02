// Command docs generates the static Go API site. Run it from the module root.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"html/template"
	"os"
	"os/exec"
	"path/filepath"
)

func main() {
	out := flag.String("out", "site", "output directory")
	flag.Parse()
	if err := build(*out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func build(out string) error {
	cmd := exec.Command("go", "doc", "-all", ".")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	api, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("generate API documentation: %w: %s", err, stderr.String())
	}
	t, err := template.New("index").Parse(page)
	if err != nil {
		return err
	}
	var rendered bytes.Buffer
	if err := t.Execute(&rendered, string(api)); err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "index.html"), rendered.Bytes(), 0644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, ".nojekyll"), nil, 0644)
}

const page = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Riptide-GO documentation</title>
  <style>
    body { max-width: 72rem; margin: 3rem auto; padding: 0 1.25rem; font: 1rem/1.6 system-ui, sans-serif; color: #172b3a; background: #fafcfe; }
    a { color: #005ea8; }
    nav a { margin-right: 1.25rem; }
    pre { padding: 1.25rem; overflow: auto; background: #edf2f7; border: 1px solid #cbd5df; border-radius: .4rem; font-size: .9rem; }
    code { font-family: ui-monospace, monospace; }
    h1, h2 { line-height: 1.25; }
  </style>
</head>
<body>
  <header>
    <h1>Riptide-GO</h1>
    <p>Go networking with Riptide-compatible UDP and TCP packet formats.</p>
    <nav aria-label="Documentation">
      <a href="#getting-started">Getting started</a>
      <a href="#api">API reference</a>
      <a href="https://github.com/lbarcl/Riptide-GO/blob/main/README.md">Usage guide</a>
      <a href="https://github.com/lbarcl/Riptide-GO">Source</a>
    </nav>
  </header>
  <main>
    <section id="getting-started">
      <h2>Getting started</h2>
      <p>Install with Go 1.22 or newer:</p>
      <pre><code>go get github.com/lbarcl/Riptide-GO</code></pre>
      <p>Import the module as <code>riptide</code>. Create UDP peers with <code>NewServer()</code> and <code>NewClient()</code>, or TCP peers with <code>NewTCPServer()</code> and <code>NewTCPClient()</code>.</p>
      <p>Register callbacks or message handlers, start the server, connect the client, and call <code>Update()</code> regularly on each peer. Use each peer from one goroutine. See the usage guide for complete server and client examples and compatibility limits.</p>
    </section>
    <section id="api">
      <h2>API reference</h2>
      <p>Generated from the exported Go declarations and comments in this revision.</p>
      <pre><code>{{.}}</code></pre>
    </section>
  </main>
</body>
</html>
`
