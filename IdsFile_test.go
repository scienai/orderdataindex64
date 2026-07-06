package orderdataindex64

import (
	"bytes"
	"fmt"
	"io/ioutil"
	"math/rand"
	_ "net/http/pprof"
	"sort"
	"testing"
	"time"

	"github.com/scienai/toolfunc"
)

func TestIdsQuickFindEqual(t *testing.T) {
	seed := time.Now().UnixNano()
	seed = 1691913416617110900
	fmt.Println("TestIdsQuickFindEqual seed", seed)
	rand.Seed(seed)
	cnt := 100000 + rand.Intn(200000)
	var ctt []byte = make([]byte, cnt*5)
	//ctt, _ = ioutil.ReadFile(`M:\work\code\go\src\linbo.ga\orderdataindex64\ads`)
	curi := uint64(0)
	precuri := uint64(0)
	for i := 0; i < cnt*5; i += 5 {
		curi += uint64(rand.Intn(30))
		if precuri == curi {
			i -= 5
			continue
		}
		precuri = curi
		toolfunc.BytesPutUint64(ctt[i:i+5], 5, curi)
	}

	keys := make(map[string]int, 0)
	ks := []string{}
	for i := len(ctt) - 5; i >= 0; i -= 5 {
		keys[string(ctt[i:i+5])] = i
		ks = append(ks, string(ctt[i:i+5]))
	}
	sort.Strings(ks)

	for _, k := range ks {
		if bytes.Compare([]byte(k), []byte{0, 0, 0, 3, 54}) == 0 {
			fmt.Println("error")
		}
		v := keys[k]
		pos := BytesQuickFindEqualAsc(ctt, 5, []byte(k), 0, len(ctt))
		if pos == -1 {
			fmt.Println("k,v", []byte(k), v)
			panic("error")
		}
		if pos != v {
			fmt.Println("k,v", []byte(k), v, pos)
			panic("error")
		}
	}
}

func TestIdsQuickFindNext(t *testing.T) {
	ctt, _ := ioutil.ReadFile(`M:\work\code\go\src\linbo.ga\orderdataindex64\ads`)
	preu := uint64(0)
	keysnext := make(map[string]string, 0)
	keysnext2 := make(map[string]string, 0)
	kdk := make([]byte, 5)
	for i := 0; i < len(ctt); i += 5 {
		u := toolfunc.BytesUint64(ctt[i:i+5], 5)
		if u < preu {
			panic("error")
		}
		if u-1 >= 0 {
			toolfunc.BytesPutUint64(kdk, 5, u-1)
			keysnext2[string(kdk)] = string(ctt[i : i+5])
		}
		preu = u
		if i+2*5 <= len(ctt) {
			if string(ctt[i:i+5]) == string([]byte{0, 124, 34, 178, 197}) {
				fmt.Println(i+5, i+2*5, ctt[i+5:i+2*5])
			}
			keysnext[string(ctt[i:i+5])] = string(ctt[i+5 : i+2*5])
		} else {
			keysnext[string(ctt[i:i+5])] = "" // []byte{}
		}
	}
	idf := NewIdsFile(`M:\work\code\go\src\linbo.ga\orderdataindex64\ads`, ctt, 5)

	for k, v := range keysnext {
		//k = string([]byte{4, 13, 151, 48, 75})
		//v = string([]byte{4, 13, 151, 60, 17})
		idf.Reset()
		nextkey := idf.QuickNextKey([]byte(k))
		if bytes.Compare(nextkey, []byte(v)) != 0 {
			fmt.Println("error:", "nextkey:", nextkey, "tarkey:", []byte(k), "V:", []byte(v), "k hex:", toolfunc.StringToHexString(k))
			panic("error")
		} else {
			//fmt.Println("right:", []byte(k), []byte(v))
		}
	}

	for k, v := range keysnext2 {
		//k = string([]byte{4, 13, 151, 60, 16})
		//v = string([]byte{4, 13, 151, 60, 17})
		idf.Reset()
		nextkey := idf.QuickNextKey([]byte(k))
		if bytes.Compare(nextkey, []byte(v)) != 0 {
			fmt.Println("error:", "nextkey:", nextkey, "tarkey:", []byte(k), "V:", []byte(v), "k hex:", toolfunc.StringToHexString(k))
			panic("error")
		} else {
			//fmt.Println("right:", []byte(k), []byte(v))
		}
	}
	idf.Close()
}

func TestIdsQuickFindPrev(t *testing.T) {
	ctt, _ := ioutil.ReadFile(`M:\work\code\go\src\linbo.ga\orderdataindex64\ads`)
	preu := ^uint64(0)
	keysnext := make(map[string]string, 0)
	keysnext2 := make(map[string]string, 0)
	kdk := make([]byte, 5)
	for i := len(ctt) - 5; i >= 0; i -= 5 {
		u := toolfunc.BytesUint64(ctt[i:i+5], 5)
		if u > preu {
			panic("error")
		}
		if u+1 >= 0 {
			toolfunc.BytesPutUint64(kdk, 5, u+1)
			keysnext2[string(kdk)] = string(ctt[i : i+5])
		}
		preu = u
		if i-5 >= 0 {
			keysnext[string(ctt[i:i+5])] = string(ctt[i-5 : i])
		} else {
			keysnext[string(ctt[i:i+5])] = "" // []byte{}
		}
	}
	idf := NewIdsFile(`M:\work\code\go\src\linbo.ga\orderdataindex64\ads`, ctt, 5)

	for k, v := range keysnext {
		//k = string([]byte{1, 58, 133, 186, 225})
		//v = string([]byte{1, 58, 133, 171, 79})
		idf.Reset()
		prevkey := idf.QuickPreviousKey([]byte(k))
		if bytes.Compare(prevkey, []byte(v)) != 0 {
			fmt.Println("error:", "prevkey:", prevkey, "tarkey:", []byte(k), "V:", []byte(v), "k hex:", toolfunc.StringToHexString(k))
			panic("error")
		} else {
			//fmt.Println("right:", []byte(k), []byte(v))
		}
	}

	for k, v := range keysnext2 {
		//k = string([]byte{2, 77, 231, 237, 116})
		//v = string([]byte{2, 77, 231, 237, 115})
		idf.Reset()
		prevkey := idf.QuickPreviousKey([]byte(k))
		if bytes.Compare(prevkey, []byte(v)) != 0 {
			fmt.Println("error:", "prevkey:", prevkey, "tarkey:", []byte(k), "V:", []byte(v), "k hex:", toolfunc.StringToHexString(k))
			panic("error")
		} else {
			//fmt.Println("right:", []byte(k), []byte(v))
		}
	}
	idf.Close()
}

func TestIdsQuickFindPrev2(t *testing.T) {

	idf := NewIdsFile(`[path]`, []byte{0, 0, 0, 10, 0, 0, 0, 11, 0, 0, 0, 12, 0, 0, 0, 13, 0, 0, 0, 14}, 4)
	idf.prevcurpos = 8
	fmt.Println(idf.QuickPreviousKey([]byte{0, 0, 0, 2}))

	idf.Close()
}
