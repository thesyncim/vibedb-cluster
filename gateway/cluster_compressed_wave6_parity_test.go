package gateway

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-cluster/distribution"
	"github.com/thesyncim/vibedb-cluster/internal/rafttransport"
	"github.com/thesyncim/vibedb-cluster/internal/serviceauthz"
)

func TestLiveRF3ClusterCompressedWave6Parity(t *testing.T) {
	const (
		salesDDL  = `CREATE TABLE sales (id BIGINT PRIMARY KEY, region TEXT, status TEXT, cents BIGINT, sku TEXT) USING columnar`
		offersDDL = `CREATE TABLE offers (sku TEXT PRIMARY KEY, active BOOLEAN NOT NULL) USING columnar`
	)

	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{71, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{72, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x71}
	userNode := rafttransport.NodeID{0x81}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	salesGroup := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "sales-data", shard: "all", allocGen: 1, keyRange: fullRange,
		baseTable: "sales", baseCreateSQL: salesDDL, nodeBase: 0x50, groupSalt: 0x71, endpointPref: "sale",
	})
	offersGroup := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "offers-data", shard: "all", allocGen: 2, keyRange: fullRange,
		baseTable: "offers", baseCreateSQL: offersDDL, nodeBase: 0x60, groupSalt: 0x72, endpointPref: "off",
	})

	salesManifest, err := distribution.NewManifest("sales-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"sale-a", "sale-b", "sale-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	offersManifest, err := distribution.NewManifest("offers-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"off-a", "off-b", "off-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "sales-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "offers-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "sales", Distribution: "sales-data", Columns: []string{"/id"}},
			{Table: "offers", Distribution: "offers-data", Columns: []string{"/sku"}},
		},
		Manifests: []*distribution.Manifest{salesManifest, offersManifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"sale-a": "127.0.0.2:43101", "sale-b": "127.0.0.2:43102", "sale-c": "127.0.0.2:43103",
		"sale-native-a": salesGroup.rpcAddrs[0], "sale-native-b": salesGroup.rpcAddrs[1], "sale-native-c": salesGroup.rpcAddrs[2],
		"sale-control-a": "127.0.0.2:43301", "sale-control-b": "127.0.0.2:43302", "sale-control-c": "127.0.0.2:43303",

		"off-a": "127.0.0.2:44101", "off-b": "127.0.0.2:44102", "off-c": "127.0.0.2:44103",
		"off-native-a": offersGroup.rpcAddrs[0], "off-native-b": offersGroup.rpcAddrs[1], "off-native-c": offersGroup.rpcAddrs[2],
		"off-control-a": "127.0.0.2:44301", "off-control-b": "127.0.0.2:44302", "off-control-c": "127.0.0.2:44303",
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{salesGroup.descriptor, offersGroup.descriptor},
		[]ReplicatedTableProfile{salesGroup.profile, offersGroup.profile},
		[]ReplicatedTableDeclaration{
			{Table: "sales", CreateTable: salesDDL},
			{Table: "offers", CreateTable: offersDDL},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, _, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snap)
	c := openSQLDiagnosticWireSession(t, server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, c, sqlText, 20*time.Second)
	}

	wireRequireOK(t, q(`INSERT INTO offers (sku, active) VALUES ('sku-a', true), ('sku-b', true), ('sku-c', false)`), 'I')

	type saleRec struct {
		id     int
		region string
		status string
		cents  int64
		sku    string
		skuNil bool
		cNil   bool
	}
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	statuses := []string{"paid", "settled", "pending", "refunded"}
	skus := []string{"sku-a", "sku-b", "sku-c", "sku-missing"}
	const nRows = 128
	recs := make([]saleRec, nRows)
	var b strings.Builder
	b.WriteString(`INSERT INTO sales (id, region, status, cents, sku) VALUES `)
	for i := range nRows {
		if i > 0 {
			b.WriteByte(',')
		}
		r := saleRec{
			id:     i + 1,
			region: regions[i%len(regions)],
			status: statuses[(i/3)%len(statuses)],
			cents:  int64((i%17)+1) * 100,
			sku:    skus[i%len(skus)],
			skuNil: i%19 == 0,
			cNil:   i%23 == 0,
		}
		recs[i] = r
		skuSQL := fmt.Sprintf("'%s'", r.sku)
		if r.skuNil {
			skuSQL = "NULL"
		}
		centsSQL := fmt.Sprintf("%d", r.cents)
		if r.cNil {
			centsSQL = "NULL"
		}
		fmt.Fprintf(&b, "(%d, '%s', '%s', %s, %s)", r.id, r.region, r.status, centsSQL, skuSQL)
	}
	wireRequireOK(t, q(b.String()), 'I')

	// Compute ground-truth results in Go.
	var wantFltCnt, wantFltSum, wantFltMin, wantFltMax int64
	wantFltHas := false
	var wantOrCnt, wantOrSum int64
	var paidCents []int64
	type agg struct {
		cnt  int64
		sum  int64
		min  int64
		max  int64
		has  bool
		cCnt int64
	}
	g1 := map[string]*agg{}
	g2 := map[[2]string]*agg{}
	var wantExists, wantNotExists int64
	for _, r := range recs {
		if !r.skuNil && r.status != "pending" && r.status != "refunded" && r.region != "ap-south" {
			wantFltCnt++
			if !r.cNil {
				wantFltSum += r.cents
				if !wantFltHas || r.cents < wantFltMin {
					wantFltMin = r.cents
				}
				if !wantFltHas || r.cents > wantFltMax {
					wantFltMax = r.cents
				}
				wantFltHas = true
			}
		}
		if r.status == "paid" || r.status == "settled" {
			wantOrCnt++
			if !r.cNil {
				wantOrSum += r.cents
			}
		}
		if r.status == "paid" && !r.cNil {
			paidCents = append(paidCents, r.cents)
		}
		a1 := g1[r.region]
		if a1 == nil {
			a1 = &agg{}
			g1[r.region] = a1
		}
		a1.cnt++
		k2 := [2]string{r.region, r.status}
		a2 := g2[k2]
		if a2 == nil {
			a2 = &agg{}
			g2[k2] = a2
		}
		a2.cnt++
		if !r.cNil {
			a1.sum += r.cents
			a1.cCnt++
			if !a1.has || r.cents < a1.min {
				a1.min = r.cents
			}
			if !a1.has || r.cents > a1.max {
				a1.max = r.cents
			}
			a1.has = true
			a2.sum += r.cents
			a2.cCnt++
			if !a2.has || r.cents < a2.min {
				a2.min = r.cents
			}
			if !a2.has || r.cents > a2.max {
				a2.max = r.cents
			}
			a2.has = true
		}
		if !r.skuNil && (r.sku == "sku-a" || r.sku == "sku-b") {
			wantExists++
		} else {
			wantNotExists++
		}
	}

	// 1. IS NOT NULL + NOT IN + != filter agg.
	got := wireRows(t, q(`SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales WHERE sku IS NOT NULL AND status NOT IN ('pending', 'refunded') AND region != 'ap-south'`))
	wantStr := []string{fmt.Sprint(wantFltCnt), fmt.Sprint(wantFltSum), fmt.Sprint(wantFltMin), fmt.Sprint(wantFltMax)}
	if len(got) != 1 || !slices.Equal(got[0], wantStr) {
		t.Fatalf("filter agg got=%v want=[%v]", got, wantStr)
	}

	// 2. Same-column OR -> compressed IN.
	got = wireRows(t, q(`SELECT COUNT(*), SUM(cents) FROM sales WHERE status = 'paid' OR status = 'settled'`))
	wantOr := []string{fmt.Sprint(wantOrCnt), fmt.Sprint(wantOrSum)}
	if len(got) != 1 || !slices.Equal(got[0], wantOr) {
		t.Fatalf("same-col OR got=%v want=[%v]", got, wantOr)
	}

	unquote := func(s string) string {
		return strings.Trim(s, `"`)
	}

	// 3. 1-col fused dictionary GROUP BY.
	got = wireRows(t, q(`SELECT region, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region ORDER BY region`))
	if len(got) != len(g1) {
		t.Fatalf("GROUP BY region rows=%d want=%d (%v)", len(got), len(g1), got)
	}
	for _, row := range got {
		rk := unquote(row[0])
		a := g1[rk]
		if a == nil {
			t.Fatalf("unexpected region %q", row[0])
		}
		want := []string{row[0], fmt.Sprint(a.cnt), fmt.Sprint(a.sum), fmt.Sprint(a.min), fmt.Sprint(a.max)}
		if !slices.Equal(row, want) {
			t.Fatalf("GROUP BY region row=%v want=%v", row, want)
		}
	}

	// 4. 2-col fused dictionary GROUP BY.
	got = wireRows(t, q(`SELECT region, status, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region, status ORDER BY region, status`))
	if len(got) != len(g2) {
		t.Fatalf("GROUP BY region,status rows=%d want=%d (%v)", len(got), len(g2), got)
	}
	for _, row := range got {
		a := g2[[2]string{unquote(row[0]), unquote(row[1])}]
		if a == nil {
			t.Fatalf("unexpected group (%q,%q)", row[0], row[1])
		}
		want := []string{row[0], row[1], fmt.Sprint(a.cnt), fmt.Sprint(a.sum), fmt.Sprint(a.min), fmt.Sprint(a.max)}
		if !slices.Equal(row, want) {
			t.Fatalf("GROUP BY region,status row=%v want=%v", row, want)
		}
	}

	// 5. DISTINCT 1-col and 2-col.
	got = wireRows(t, q(`SELECT DISTINCT region FROM sales ORDER BY region`))
	if len(got) != len(g1) {
		t.Fatalf("DISTINCT region rows=%d want=%d (%v)", len(got), len(g1), got)
	}
	got = wireRows(t, q(`SELECT DISTINCT region, status FROM sales ORDER BY region, status`))
	if len(got) != len(g2) {
		t.Fatalf("DISTINCT region,status rows=%d want=%d (%v)", len(got), len(g2), got)
	}

	// 6. Filtered compressed Top-K.
	slices.SortFunc(paidCents, func(a, b int64) int {
		if a > b {
			return -1
		}
		if a < b {
			return 1
		}
		return 0
	})
	got = wireRows(t, q(`SELECT id, cents FROM sales WHERE status = 'paid' AND cents IS NOT NULL ORDER BY cents DESC LIMIT 5`))
	if len(got) != 5 {
		t.Fatalf("Top-K len=%d want=5 (%v)", len(got), got)
	}
	for i := range 5 {
		if got[i][1] != fmt.Sprint(paidCents[i]) {
			t.Fatalf("Top-K row %d cents=%s want=%d", i, got[i][1], paidCents[i])
		}
	}

	// 7. Semi/anti join EXISTS / NOT EXISTS against active offers.
	got = wireRows(t, q(`SELECT COUNT(*) FROM sales s WHERE EXISTS (SELECT 1 FROM offers o WHERE o.sku = s.sku AND o.active = true)`))
	if len(got) != 1 || got[0][0] != fmt.Sprint(wantExists) {
		t.Fatalf("EXISTS got=%v want=[[%d]]", got, wantExists)
	}
	got = wireRows(t, q(`SELECT COUNT(*) FROM sales s WHERE NOT EXISTS (SELECT 1 FROM offers o WHERE o.sku = s.sku AND o.active = true)`))
	if len(got) != 1 || got[0][0] != fmt.Sprint(wantNotExists) {
		t.Fatalf("NOT EXISTS got=%v want=[[%d]]", got, wantNotExists)
	}
}
