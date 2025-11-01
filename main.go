package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

type result struct {
	page string
	link string
	code int
	err  error
}

func main() {
	var start string
	if len(os.Args) >= 2 {
		start = os.Args[1]
	} else {
		// URL via stdin
		fmt.Print("Enter start URL: ")
		var input string
		_, err := fmt.Fscanln(os.Stdin, &input)
		if err != nil {
			fmt.Fprintln(os.Stderr, "failed to read start url from stdin:", err)
			os.Exit(1)
		}
		start = strings.TrimSpace(input)
		if start == "" {
			fmt.Fprintln(os.Stderr, "no start url provided")
			os.Exit(1)
		}
	}

	u, err := url.Parse(start)
	if err != nil {
		log.Fatalf("invalid start url: %v", err)
	}

	// channels and state
	pagesCh := make(chan string)
	resultsCh := make(chan result)
	var wg sync.WaitGroup

	// visited pages
	visited := struct {
		m map[string]struct{}
		sync.Mutex
	}{m: make(map[string]struct{})}

	checked := struct {
		m map[string]int
		sync.Mutex
	}{m: make(map[string]int)}

	var linkWg sync.WaitGroup
	allRefs := struct {
		n int
		sync.Mutex
	}{}

	// worker to process pages: fetch page, parse anchors, emit links
	processPage := func(pageURL string) {
		defer wg.Done()
		links, err := extractLinks(pageURL)
		if err != nil {
			// still report the page itself as failed
			resultsCh <- result{page: pageURL, link: pageURL, code: 0, err: err}
			return
		}

		for _, l := range links {
			absolute := toAbs(pageURL, l)
			if absolute == "" {
				continue
			}
			// count this link occurrence
			allRefs.Lock()
			allRefs.n++
			allRefs.Unlock()
			checked.Lock()
			_, seen := checked.m[absolute]
			if !seen {
				checked.m[absolute] = 0
				linkWg.Add(1)
				go func(link string) {
					defer linkWg.Done()
					code, err := checkLink(link)
					resultsCh <- result{page: pageURL, link: link, code: code, err: err}
					checked.Lock()
					checked.m[link] = code
					checked.Unlock()
				}(absolute)
			}
			checked.Unlock()

			lu, err := url.Parse(absolute)
			if err != nil {
				continue
			}
			if sameDomain(u, lu) {
				visited.Lock()
				if _, seen := visited.m[absolute]; !seen {
					visited.m[absolute] = struct{}{}
					wg.Add(1)
					pagesCh <- absolute
				}
				visited.Unlock()
			}
		}
	}

	// start a goroutine to close resultsCh when all done
	go func() {
		wg.Wait()
		linkWg.Wait()
		close(resultsCh)
	}()

	// initial seed
	visited.Lock()
	visited.m[start] = struct{}{}
	visited.Unlock()
	wg.Add(1)
	go func() { pagesCh <- start }()

	go func() {
		for p := range pagesCh {
			go processPage(p)
		}
	}()

	go func() {
		// wait all pages scheduled/processed
		wg.Wait()
		close(pagesCh)
	}()

	// collect results
	deadLinks := make(map[string]int)
	validLinks := make(map[string]int)
	errorsMap := make(map[string]error)

	timeout := time.After(120 * time.Second)
	for {
		select {
		case r, ok := <-resultsCh:
			if !ok {
				// finished
				fmt.Println("\nDeadLinks:")
				for l, code := range deadLinks {
					fmt.Printf("%s (status=%d)\n", l, code)
				}
				allRefs.Lock()
				total := allRefs.n
				allRefs.Unlock()
				fmt.Printf("\nnumber of links = %d\n", total)
				fmt.Printf("total of deadlinks = %d\n", len(deadLinks))
				valid := total - len(deadLinks)
				fmt.Printf("total of valid links = %d\n", valid)
				return
			}
			if r.err != nil {
				errorsMap[r.link] = r.err
				continue
			}
			if r.code >= 400 {
				deadLinks[r.link] = r.code
			} else {
				validLinks[r.link] = r.code
			}
		case <-timeout:
			fmt.Println("Timeout reached before finishing checks")
			fmt.Println("Partial DeadLinks:")
			for l, code := range deadLinks {
				fmt.Printf("%s (status=%d)\n", l, code)
			}
			allRefs.Lock()
			total := allRefs.n
			allRefs.Unlock()
			fmt.Printf("\n#all links = %d\n", total)
			fmt.Printf("#deadlinks = %d\n", len(deadLinks))
			valid := total - len(deadLinks)
			fmt.Printf("#valid links = %d\n", valid)
			return
		}
	}
}

func extractLinks(page string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", page, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("page returned status %d", resp.StatusCode)
	}

	z := html.NewTokenizer(resp.Body)
	var links []string
	for {
		tt := z.Next()
		switch tt {
		case html.ErrorToken:
			if z.Err() != nil {
				// io.EOF expected
				return links, nil
			}
			return links, nil
		case html.StartTagToken, html.SelfClosingTagToken:
			t := z.Token()
			if t.Data == "a" {
				for _, a := range t.Attr {
					if a.Key == "href" {
						links = append(links, a.Val)
					}
				}
			}
		}
	}
}

func checkLink(link string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "HEAD", link, nil)
	if err != nil {
		return 0, err
	}
	// follow redirects
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			return nil
		},
		Timeout: 15 * time.Second,
	}
	resp, err := client.Do(req)
	if err != nil {
		req2, err2 := http.NewRequestWithContext(ctx, "GET", link, nil)
		if err2 != nil {
			return 0, err
		}
		resp2, err2 := client.Do(req2)
		if err2 != nil {
			return 0, err2
		}
		defer resp2.Body.Close()
		return resp2.StatusCode, nil
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

func toAbs(base, href string) string {
	href = strings.TrimSpace(href)
	if href == "" || strings.HasPrefix(href, "#") {
		return ""
	}
	u, err := url.Parse(href)
	if err != nil {
		return ""
	}
	if u.IsAbs() {
		return u.String()
	}
	bu, err := url.Parse(base)
	if err != nil {
		return ""
	}
	return bu.ResolveReference(u).String()
}

func sameDomain(a, b *url.URL) bool {
	return a.Hostname() == b.Hostname()
}
