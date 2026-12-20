package icuregex

import (
	"regexp"
	"testing"
)

var benchSubjects = []string{"alice@example.com", "Bob Smith 1234", "no match here at all, really", "ÇağrıŞimşek ünlü"}

func BenchmarkMatchString(b *testing.B) {
	for _, p := range []string{`^al`, `[0-9]+`, `@example\.com$`, `(?i)şimşek`} {
		re, err := Compile(p, Options{})
		if err != nil {
			b.Fatal(err)
		}
		gre := regexp.MustCompile(p)
		b.Run("icu "+p, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := re.MatchString(benchSubjects[i%len(benchSubjects)], Limits{TimeLimit: 32, StackLimit: 8000000}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("go "+p, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				gre.MatchString(benchSubjects[i%len(benchSubjects)])
			}
		})
	}
}
