package aggregator

// pSquare is a streaming quantile estimator implementing Jain & Chlamtac's
// P-Square algorithm (1985). It estimates a single p-quantile using constant
// memory (five markers) without storing the observed values.
//
// The estimate is deterministic: feeding the same values in the same order
// always yields the same result. This matters because rollups must be
// reproducible across restarts and replays.
//
// P-Square is an approximation. It is accurate for unimodal-ish distributions
// with enough samples and degrades for very small sample counts; for fewer
// than five observations the exact order statistic is returned.
type pSquare struct {
	p     float64    // target quantile in (0,1)
	n     [5]int     // marker positions (1-based counts)
	np    [5]float64 // desired marker positions
	dn    [5]float64 // increments for desired positions
	q     [5]float64 // marker heights (the estimated values)
	count int        // total observations
	init  [5]float64 // first five observations, before markers are seeded
}

func newPSquare(p float64) *pSquare {
	return &pSquare{p: p}
}

// observe feeds a single value into the estimator.
func (ps *pSquare) observe(x float64) {
	if ps.count < 5 {
		ps.init[ps.count] = x
		ps.count++
		if ps.count == 5 {
			ps.seed()
		}
		return
	}
	ps.count++

	// Find the cell k such that q[k] <= x < q[k+1], adjusting bounds.
	var k int
	switch {
	case x < ps.q[0]:
		ps.q[0] = x
		k = 0
	case x >= ps.q[4]:
		ps.q[4] = x
		k = 3
	default:
		k = 0
		for i := 1; i < 5; i++ {
			if x < ps.q[i] {
				k = i - 1
				break
			}
		}
	}

	// Increment positions of markers above the cell.
	for i := k + 1; i < 5; i++ {
		ps.n[i]++
	}
	for i := 0; i < 5; i++ {
		ps.np[i] += ps.dn[i]
	}

	// Adjust interior markers if needed.
	for i := 1; i < 4; i++ {
		d := ps.np[i] - float64(ps.n[i])
		if (d >= 1 && ps.n[i+1]-ps.n[i] > 1) || (d <= -1 && ps.n[i-1]-ps.n[i] < -1) {
			sign := 1.0
			if d < 0 {
				sign = -1.0
			}
			qp := ps.parabolic(i, sign)
			if ps.q[i-1] < qp && qp < ps.q[i+1] {
				ps.q[i] = qp
			} else {
				ps.q[i] = ps.linear(i, int(sign))
			}
			ps.n[i] += int(sign)
		}
	}
}

// seed initialises the five markers from the first five observations.
func (ps *pSquare) seed() {
	s := ps.init
	// Sort the five seed values.
	for i := 1; i < 5; i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
	for i := 0; i < 5; i++ {
		ps.q[i] = s[i]
		ps.n[i] = i + 1
	}
	ps.np[0] = 1
	ps.np[1] = 1 + 2*ps.p
	ps.np[2] = 1 + 4*ps.p
	ps.np[3] = 3 + 2*ps.p
	ps.np[4] = 5

	ps.dn[0] = 0
	ps.dn[1] = ps.p / 2
	ps.dn[2] = ps.p
	ps.dn[3] = (1 + ps.p) / 2
	ps.dn[4] = 1
}

func (ps *pSquare) parabolic(i int, d float64) float64 {
	ni := float64(ps.n[i])
	nim := float64(ps.n[i-1])
	nip := float64(ps.n[i+1])
	return ps.q[i] + d/(nip-nim)*
		((ni-nim+d)*(ps.q[i+1]-ps.q[i])/(nip-ni)+
			(nip-ni-d)*(ps.q[i]-ps.q[i-1])/(ni-nim))
}

func (ps *pSquare) linear(i, d int) float64 {
	return ps.q[i] + float64(d)*(ps.q[i+d]-ps.q[i])/float64(ps.n[i+d]-ps.n[i])
}

// value returns the current quantile estimate. For fewer than five
// observations it returns the exact order statistic of the buffered values.
func (ps *pSquare) value() float64 {
	if ps.count == 0 {
		return 0
	}
	if ps.count < 5 {
		s := make([]float64, ps.count)
		copy(s, ps.init[:ps.count])
		for i := 1; i < len(s); i++ {
			for j := i; j > 0 && s[j-1] > s[j]; j-- {
				s[j-1], s[j] = s[j], s[j-1]
			}
		}
		// Nearest-rank index into the buffered, sorted values.
		idx := int(ps.p * float64(len(s)-1))
		if idx < 0 {
			idx = 0
		}
		if idx >= len(s) {
			idx = len(s) - 1
		}
		return s[idx]
	}
	return ps.q[2]
}
