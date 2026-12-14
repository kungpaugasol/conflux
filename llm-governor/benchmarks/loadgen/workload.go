package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strings"
)

type sample struct {
	Prompt    string
	Model     string
	MaxTokens int
	Stream    bool
	Repeat    bool
}

type workload interface {
	Next() sample
}

var uniqueAdjectives = []string{
	"alpine", "bilingual", "ceramic", "distant", "electric", "forensic", "glacial", "harmonic",
	"industrial", "jovial", "kinetic", "lunar", "magnetic", "nautical", "opaque", "polar",
	"quantum", "radiant", "solar", "tactile", "urban", "volcanic", "wooden", "zesty",
}
var uniqueNouns = []string{
	"anchor", "beacon", "canyon", "delta", "engine", "fjord", "garden", "harbor",
	"island", "journal", "kernel", "lantern", "meadow", "nebula", "orchard", "planet",
	"quartz", "river", "signal", "tundra", "umbrella", "valley", "workshop", "zenith",
}
var uniqueVerbs = []string{
	"assembles", "balances", "calibrates", "decodes", "estimates", "filters", "gathers", "harvests",
	"inspects", "joins", "keeps", "layers", "measures", "navigates", "observes", "paints",
	"queries", "records", "samples", "traces", "updates", "verifies", "wires", "yields",
}
var uniquePlaces = []string{
	"arctic station", "botanical archive", "coastal observatory", "desert depot",
	"eastern foundry", "forest clinic", "harbor library", "island laboratory",
	"mountain exchange", "northern vineyard", "river terminal", "southern bazaar",
}
var uniqueTemplates = []string{
	"Summarize how the %s %s %s the %s near the %s.",
	"Explain why a %s %s %s two %s beside the %s.",
	"Describe the %s %s that %s each %s inside the %s.",
	"Compare every %s %s that %s the %s around the %s.",
	"Outline the steps where the %s %s %s one %s beyond the %s.",
	"Report on the %s %s which %s a %s above the %s.",
}

func mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func uniqueClause(seed, seq int64, words int) string {
	state := uint64(seed)*0x9e3779b97f4a7c15 + uint64(seq)*0xbf58476d1ce4e5b9 + 0x1234567
	next := func() uint64 {
		state = mix64(state)
		return state
	}
	if words >= 8 {
		tpl := uniqueTemplates[int(next()%uint64(len(uniqueTemplates)))]
		return fmt.Sprintf(
			tpl,
			uniqueAdjectives[int(next()%uint64(len(uniqueAdjectives)))],
			uniqueNouns[int(next()%uint64(len(uniqueNouns)))],
			uniqueVerbs[int(next()%uint64(len(uniqueVerbs)))],
			uniqueNouns[int(next()%uint64(len(uniqueNouns)))],
			uniquePlaces[int(next()%uint64(len(uniquePlaces)))],
		)
	}
	parts := make([]string, 0, words)
	for i := 0; i < words; i++ {
		choice := next() % 3
		switch choice {
		case 0:
			parts = append(parts, uniqueAdjectives[int(next()%uint64(len(uniqueAdjectives)))])
		case 1:
			parts = append(parts, uniqueNouns[int(next()%uint64(len(uniqueNouns)))])
		default:
			parts = append(parts, uniqueVerbs[int(next()%uint64(len(uniqueVerbs)))])
		}
	}
	return strings.Join(parts, " ")
}

type promptFixture struct {
	Version string   `json:"version"`
	Prompts []string `json:"prompts"`
}

type paraphrasePair struct {
	ID         string `json:"id"`
	Base       string `json:"base"`
	Paraphrase string `json:"paraphrase"`
}

type paraphraseFixture struct {
	Version string           `json:"version"`
	Pairs   []paraphrasePair `json:"pairs"`
}

type baseWorkload struct {
	models    []string
	modelSeq  int64
	seed      int64
	prompts   []string
	uniqueSeq int64
}

func (w *baseWorkload) nextModel() string {
	if len(w.models) == 0 {
		return "standard"
	}
	m := w.models[int(w.modelSeq)%len(w.models)]
	w.modelSeq++
	return m
}

func (w *baseWorkload) nextUniquePrompt(template string) string {
	n := w.uniqueSeq
	w.uniqueSeq++
	clause := uniqueClause(w.seed, n, 10)
	suffix := fmt.Sprintf("[seed=%d case=%d]", w.seed, n)
	if strings.Contains(template, "{n}") {
		return strings.ReplaceAll(template, "{n}", fmt.Sprintf("%d", n)) + " " + clause + " " + suffix
	}
	return template + " " + clause + " " + suffix
}

type w1Workload struct{ baseWorkload }

func (w *w1Workload) Next() sample {
	prompt := fmt.Sprintf("Small request %d [seed=%d]: %s", w.uniqueSeq, w.seed, uniqueClause(w.seed, w.uniqueSeq, 10))
	w.uniqueSeq++
	return sample{Prompt: prompt, Model: w.nextModel(), MaxTokens: 16, Stream: false}
}

type w2Workload struct{ baseWorkload }

func (w *w2Workload) Next() sample {
	prompt := fmt.Sprintf("Streaming request %d [seed=%d]: write a 200 token response about %s", w.uniqueSeq, w.seed, uniqueClause(w.seed, w.uniqueSeq, 10))
	w.uniqueSeq++
	return sample{Prompt: prompt, Model: w.nextModel(), MaxTokens: 200, Stream: true}
}

type w3Workload struct {
	baseWorkload
	repeatRate float64
	reps       int
	seen       []sample
	rng        *rand.Rand
	repeats    int64
	total      int64
}

func newW3Workload(base baseWorkload, rate float64, seed int64) *w3Workload {
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}
	return &w3Workload{
		baseWorkload: base,
		repeatRate:   rate,
		reps:         int(math.Round(rate * 10)),
		rng:          rand.New(rand.NewSource(seed ^ 0x5eed1234)),
	}
}

func (w *w3Workload) Next() sample {
	var out sample
	isRepeat := false
	if w.reps > 0 && len(w.seen) > 0 {
		pos := int(w.total % 10)
		if pos >= 10-w.reps {
			out = w.seen[w.rng.Intn(len(w.seen))]
			out.Repeat = true
			isRepeat = true
		}
	}
	if !isRepeat {
		template := "Replay mix request {n}: explain the routing status for tenant cohort."
		if len(w.prompts) > 0 {
			template = w.prompts[int(w.uniqueSeq)%len(w.prompts)]
		}
		out = sample{
			Prompt:    w.nextUniquePrompt(template),
			Model:     w.nextModel(),
			MaxTokens: 16,
			Stream:    false,
		}
	}
	w.seen = append(w.seen, sample{Prompt: out.Prompt, Model: out.Model, MaxTokens: out.MaxTokens, Stream: out.Stream})
	w.total++
	if isRepeat {
		w.repeats++
	}
	return out
}

type w4Workload struct {
	baseWorkload
	pairs     []paraphrasePair
	mode      string
	seedIndex int64
}

func (w *w4Workload) Next() sample {
	if len(w.pairs) == 0 {
		prompt := fmt.Sprintf("Paraphrase request %d", w.uniqueSeq)
		w.uniqueSeq++
		return sample{Prompt: prompt, Model: w.nextModel(), MaxTokens: 16}
	}
	i := int(w.seedIndex % int64(len(w.pairs)))
	w.seedIndex++
	pair := w.pairs[i]
	prompt := pair.Paraphrase
	if w.mode == "base" {
		prompt = pair.Base
	}
	model := w.models[0]
	if len(w.models) > 0 {
		model = w.models[i%len(w.models)]
	}
	return sample{Prompt: prompt, Model: model, MaxTokens: 16}
}

type w5Workload struct{ baseWorkload }

var largePromptBlock = "Large prompt context block alpha beta gamma delta epsilon zeta eta theta. "

func (w *w5Workload) Next() sample {
	const targetChars = 32768
	prefix := fmt.Sprintf("Large prompt request %d [seed=%d]: %s. ", w.uniqueSeq, w.seed, uniqueClause(w.seed, w.uniqueSeq, 10))
	w.uniqueSeq++
	content := prefix + uniqueClause(w.seed+97, w.uniqueSeq, 10) + ". "
	for len(content) < targetChars {
		content += largePromptBlock
	}
	content = content[:targetChars]
	return sample{Prompt: content, Model: w.nextModel(), MaxTokens: 16, Stream: false}
}

func loadPromptFixture(path string) ([]string, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fx promptFixture
	if err := json.Unmarshal(data, &fx); err != nil {
		return nil, err
	}
	if len(fx.Prompts) == 0 {
		return nil, errors.New("prompt fixture has no prompts")
	}
	return fx.Prompts, nil
}

func loadParaphraseFixture(path string) ([]paraphrasePair, error) {
	if path == "" {
		return nil, errors.New("paraphrase fixture path is required")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fx paraphraseFixture
	if err := json.Unmarshal(data, &fx); err != nil {
		return nil, err
	}
	if len(fx.Pairs) == 0 {
		return nil, errors.New("paraphrase fixture has no pairs")
	}
	return fx.Pairs, nil
}

func parseModels(cycle, single string) []string {
	out := make([]string, 0, 4)
	for _, part := range strings.Split(cycle, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	if len(out) == 0 {
		single = strings.TrimSpace(single)
		if single == "" {
			single = "standard"
		}
		out = append(out, single)
	}
	return out
}

func newWorkload(name string, models []string, seed int64, repeatRate float64, fixturePath string) (workload, error) {
	base := baseWorkload{models: models, seed: seed}
	switch strings.ToLower(name) {
	case "w1":
		return &w1Workload{baseWorkload: base}, nil
	case "w2":
		return &w2Workload{baseWorkload: base}, nil
	case "w3":
		prompts, err := loadPromptFixture(fixturePath)
		if err != nil {
			return nil, err
		}
		base.prompts = prompts
		return newW3Workload(base, repeatRate, seed), nil
	case "w4", "w4-seed":
		pairs, err := loadParaphraseFixture(fixturePath)
		if err != nil {
			return nil, err
		}
		mode := "paraphrase"
		if strings.ToLower(name) == "w4-seed" {
			mode = "base"
		}
		return &w4Workload{baseWorkload: base, pairs: pairs, mode: mode}, nil
	case "w5":
		return &w5Workload{baseWorkload: base}, nil
	default:
		return nil, fmt.Errorf("unknown workload %q", name)
	}
}
