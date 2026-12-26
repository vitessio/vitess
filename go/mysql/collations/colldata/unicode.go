/*
Copyright 2021 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package colldata

import (
	"bytes"
	"math"
	"math/bits"
	"slices"
	"unicode/utf8"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/collations/charset"
	"vitess.io/vitess/go/vt/vthash"
)

type Collation_unicode_general_ci struct {
	id      collations.ID
	name    string
	unicase *UnicaseInfo
	charset charset.Charset
}

func (c *Collation_unicode_general_ci) ID() collations.ID {
	return c.id
}

func (c *Collation_unicode_general_ci) Name() string {
	return c.name
}

func (c *Collation_unicode_general_ci) Charset() charset.Charset {
	return c.charset
}

func (c *Collation_unicode_general_ci) IsBinary() bool {
	return false
}

func (c *Collation_unicode_general_ci) Collate(left, right []byte, isPrefix bool) int {
	unicaseInfo := c.unicase
	cs := c.charset

	for len(left) > 0 && len(right) > 0 {
		l, lWidth, lOK := cs.DecodeRune(left)
		r, rWidth, rOK := cs.DecodeRune(right)

		if !lOK || !rOK {
			return bytes.Compare(left, right)
		}

		lRune := unicaseInfo.unicodeSort(l)
		rRune := unicaseInfo.unicodeSort(r)

		if lRune > rRune {
			return 1
		} else if lRune < rRune {
			return -1
		}

		left = left[lWidth:]
		right = right[rWidth:]
	}
	if isPrefix {
		return len(right)
	}
	return len(left) - len(right)
}

func (c *Collation_unicode_general_ci) WeightString(dst, src []byte, numCodepoints int) []byte {
	unicaseInfo := c.unicase
	cs := c.charset

	if numCodepoints == 0 || numCodepoints == PadToMax {
		for {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}

			src = src[width:]
			sorted := unicaseInfo.unicodeSort(r)
			dst = append(dst, byte(sorted>>8), byte(sorted))
		}

		if numCodepoints == PadToMax {
			for len(dst)+1 < cap(dst) {
				dst = append(dst, 0x00, 0x20)
			}
			if len(dst) < cap(dst) {
				dst = append(dst, 0x00)
			}
		}
	} else {
		for numCodepoints > 0 {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}

			src = src[width:]
			sorted := unicaseInfo.unicodeSort(r)
			dst = append(dst, byte(sorted>>8), byte(sorted))
			numCodepoints--
		}
		for numCodepoints > 0 {
			dst = append(dst, 0x00, 0x20)
			numCodepoints--
		}
	}

	return dst
}

func (c *Collation_unicode_general_ci) Hash(hasher *vthash.Hasher, src []byte, numCodepoints int) {
	unicaseInfo := c.unicase
	cs := c.charset

	hasher.Write64(uint64(c.id))
	left := numCodepoints
	if left == 0 {
		left = math.MaxInt32
	}

	for left > 0 {
		r, width, ok := cs.DecodeRune(src)
		if !ok {
			break
		}
		src = src[width:]
		hasher.Write16(bits.ReverseBytes16(uint16(unicaseInfo.unicodeSort(r))))
		left--
	}

	if numCodepoints > 0 {
		for left > 0 {
			hasher.Write16(bits.ReverseBytes16(0x0020))
			left--
		}
	}
}

func (c *Collation_unicode_general_ci) WeightStringLen(numBytes int) int {
	return ((numBytes + 3) / 4) * 2
}

func (c *Collation_unicode_general_ci) Wildcard(pat []byte, matchOne rune, matchMany rune, escape rune) WildcardPattern {
	sort := c.unicase.unicodeSort
	equals := func(a, b rune) bool {
		return sort(a) == sort(b)
	}
	return newUnicodeWildcardMatcher(c.charset, equals, c.Collate, pat, matchOne, matchMany, escape)
}

type Collation_unicode_bin struct {
	id      collations.ID
	name    string
	charset charset.Charset
}

func (c *Collation_unicode_bin) ID() collations.ID {
	return c.id
}

func (c *Collation_unicode_bin) Name() string {
	return c.name
}

func (c *Collation_unicode_bin) Charset() charset.Charset {
	return c.charset
}

func (c *Collation_unicode_bin) IsBinary() bool {
	return true
}

func (c *Collation_unicode_bin) Collate(left, right []byte, isPrefix bool) int {
	return collationBinary(left, right, isPrefix)
}

func (c *Collation_unicode_bin) WeightString(dst, src []byte, numCodepoints int) []byte {
	if c.charset.SupportsSupplementaryChars() {
		return c.weightStringUnicode(dst, src, numCodepoints)
	}
	return c.weightStringBMP(dst, src, numCodepoints)
}

func (c *Collation_unicode_bin) weightStringBMP(dst, src []byte, numCodepoints int) []byte {
	cs := c.charset
	if numCodepoints == 0 || numCodepoints == PadToMax {
		for {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}
			src = src[width:]
			dst = append(dst, byte(r>>8), byte(r))
		}

		if numCodepoints == PadToMax {
			for len(dst)+1 < cap(dst) {
				dst = append(dst, 0x00, 0x20)
			}
			if len(dst) < cap(dst) {
				dst = append(dst, 0x00)
			}
		}
	} else {
		for numCodepoints > 0 {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}
			src = src[width:]
			dst = append(dst, byte(r>>8), byte(r))
			numCodepoints--
		}
		for numCodepoints > 0 {
			dst = append(dst, 0x00, 0x20)
			numCodepoints--
		}
	}

	return dst
}

func (c *Collation_unicode_bin) weightStringUnicode(dst, src []byte, numCodepoints int) []byte {
	cs := c.charset
	if numCodepoints == 0 || numCodepoints == PadToMax {
		for {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}

			src = src[width:]
			dst = append(dst, byte((r>>16)&0xFF), byte((r>>8)&0xFF), byte(r&0xFF))
		}

		if numCodepoints == PadToMax {
			for len(dst)+2 < cap(dst) {
				dst = append(dst, 0x00, 0x00, 0x20)
			}
			switch cap(dst) - len(dst) {
			case 0:
			case 1:
				dst = append(dst, 0x00)
			case 2:
				dst = append(dst, 0x00, 0x00)
			default:
				panic("unreachable")
			}
		}
	} else {
		for numCodepoints > 0 {
			r, width, ok := cs.DecodeRune(src)
			if !ok {
				break
			}

			src = src[width:]
			dst = append(dst, byte((r>>16)&0xFF), byte((r>>8)&0xFF), byte(r&0xFF))
			numCodepoints--
		}
		for numCodepoints > 0 {
			dst = append(dst, 0x00, 0x00, 0x20)
			numCodepoints--
		}
	}

	return dst
}

func (c *Collation_unicode_bin) Hash(hasher *vthash.Hasher, src []byte, numCodepoints int) {
	if c.charset.SupportsSupplementaryChars() {
		c.hashUnicode(hasher, src, numCodepoints)
	} else {
		c.hashBMP(hasher, src, numCodepoints)
	}
}

func (c *Collation_unicode_bin) hashUnicode(hasher *vthash.Hasher, src []byte, numCodepoints int) {
	cs := c.charset

	hasher.Write64(uint64(c.id))
	left := numCodepoints
	if left == 0 {
		left = math.MaxInt32
	}
	for left > 0 {
		r, width, ok := cs.DecodeRune(src)
		if !ok {
			break
		}
		src = src[width:]
		hasher.Write32(bits.ReverseBytes32(uint32(r)))
		left--
	}
	if numCodepoints > 0 {
		for left > 0 {
			hasher.Write32(bits.ReverseBytes32(0x20))
			left--
		}
	}
}

func (c *Collation_unicode_bin) hashBMP(hasher *vthash.Hasher, src []byte, numCodepoints int) {
	cs := c.charset

	hasher.Write64(uint64(c.id))
	left := numCodepoints
	if left == 0 {
		left = math.MaxInt32
	}
	for left > 0 {
		r, width, ok := cs.DecodeRune(src)
		if !ok {
			break
		}
		src = src[width:]
		hasher.Write16(bits.ReverseBytes16(uint16(r)))
		left--
	}
	if numCodepoints > 0 {
		for left > 0 {
			hasher.Write16(bits.ReverseBytes16(0x20))
			left--
		}
	}
}

func (c *Collation_unicode_bin) WeightStringLen(numBytes int) int {
	return ((numBytes + 3) / 4) * 3
}

func (c *Collation_unicode_bin) Wildcard(pat []byte, matchOne rune, matchMany rune, escape rune) WildcardPattern {
	equals := func(a, b rune) bool {
		return a == b
	}
	return newUnicodeWildcardMatcher(c.charset, equals, c.Collate, pat, matchOne, matchMany, escape)
}

var _ CaseAwareCollation = (*Collation_unicode_bin)(nil)

// ToUpper appends src to dst in upper case. MySQL's _bin collations of the
// Unicode character sets change case with its default Unicode case table, which
// covers only the BMP, so characters outside it keep their case.
func (c *Collation_unicode_bin) ToUpper(dst, src []byte) []byte {
	return changeCaseUnicode(dst, src, c.charset, true)
}

// ToLower appends src to dst in lower case, with the case table that ToUpper
// uses.
func (c *Collation_unicode_bin) ToLower(dst, src []byte) []byte {
	return changeCaseUnicode(dst, src, c.charset, false)
}

// changeCaseUnicode appends src, encoded in cs, to dst with each character's
// case changed through unicaseInfo_default. Unlike MySQL, which stops changing
// case at a malformed sequence, it copies the sequence unchanged and goes on.
func changeCaseUnicode(dst, src []byte, cs charset.Charset, upper bool) []byte {
	// No mapping in the table encodes longer than its source character, so
	// reserving len(src) lets the loop append without growing dst again.
	dst = slices.Grow(dst, len(src))
	// UTF-8 text, JSON's included, is often mostly ASCII, which needs no
	// decoding.
	asciiRuns := isUTF8(cs)
	var encoded [4]byte
	for len(src) > 0 {
		if asciiRuns && src[0] < utf8.RuneSelf {
			dst, src = changeCaseASCII(dst, src, upper)
			if len(src) == 0 {
				break
			}
		}
		r, width, ok := cs.DecodeRune(src)
		if ok {
			if changed := unicaseInfo_default.changeCase(r, upper); changed != r {
				// The table maps BMP characters to BMP characters, which every
				// Unicode character set encodes in at most 4 bytes.
				if n := cs.EncodeRune(encoded[:], changed); n > 0 {
					dst = append(dst, encoded[:n]...)
					src = src[width:]
					continue
				}
			}
		}
		// DecodeRune skips at least one byte of a non-empty input.
		width = max(width, 1)
		dst = append(dst, src[:width]...)
		src = src[width:]
	}
	return dst
}

// changeCaseASCII appends the ASCII characters at the start of src, encoded in
// UTF-8, to dst with their case changed through unicaseInfo_default, and
// returns dst and the rest of src. UTF-8 encodes an ASCII character as its
// code point in one byte, and the table maps every ASCII character to an ASCII
// character, so these bytes need no charset decoding or encoding.
func changeCaseASCII(dst, src []byte, upper bool) ([]byte, []byte) {
	for i, b := range src {
		if b >= utf8.RuneSelf {
			return dst, src[i:]
		}
		dst = append(dst, byte(unicaseInfo_default.changeCase(rune(b), upper)))
	}
	return dst, nil
}

// isUTF8 reports whether cs is utf8mb3 or utf8mb4.
func isUTF8(cs charset.Charset) bool {
	switch cs.(type) {
	case charset.Charset_utf8mb3, charset.Charset_utf8mb4:
		return true
	default:
		return false
	}
}

func collationBinary(left, right []byte, rightPrefix bool) int {
	minLen := min(len(left), len(right))
	if diff := bytes.Compare(left[:minLen], right[:minLen]); diff != 0 {
		return diff
	}
	if rightPrefix {
		left = left[:minLen]
	}
	return len(left) - len(right)
}
