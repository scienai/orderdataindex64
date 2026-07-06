// idorder project memdborder.go
package orderdataindex64

import (
	"bytespool"
	"errors"
	"log"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/scienai/orderdata"
	"github.com/scienai/orderthumb"
	"github.com/scienai/toolfunc"
)

type NameValIndex struct {
	odb        *OrderIndex
	namels     []string
	condls     []string
	valuels    []string
	curvaluels [][]byte
	namedbls   []interface{}
	vallsindex []int
	vallscount []int
	valtypels  [][]byte
}

func (nvi *NameValIndex) Count() int {
	return len(nvi.vallscount)
}

func (nvi *NameValIndex) SnInitData() bool {
	return true
}

func (nvi *NameValIndex) SnCount(pi int) int { //Permutation's group's member count
	if pi >= 0 && pi < len(nvi.vallscount) {
		return nvi.vallscount[pi]
	} else {
		return 0
	}
}

func (nvi *NameValIndex) SnCur(pi int) int {
	if pi >= 0 && pi < len(nvi.vallsindex) {
		return nvi.vallsindex[pi]
	} else {
		return toolfunc.MAXINT / 2
	}
}

func (nvi *NameValIndex) SnIncreaseOne(pi int) {
	if pi >= 0 && pi < len(nvi.vallsindex) {
		nvi.vallsindex[pi] += 1
	}
}

func (nvi *NameValIndex) SnSetZero(pi int) {
	if pi >= 0 && pi < len(nvi.vallsindex) {
		nvi.vallsindex[pi] = 0
	}
}

func (nvi *NameValIndex) SnLoadData(pi int, breset bool) {
	switch nvi.namedbls[pi].(type) {
	case *IdsFile:
		if nvi.namedbls[pi].(*IdsFile) != nil {
			nvi.namedbls[pi].(*IdsFile).Close()
		}
	case *orderdata.OrderData:
		if nvi.namedbls[pi].(*orderdata.OrderData) != nil {
			nvi.namedbls[pi].(*orderdata.OrderData).Close()
		}
	case *orderthumb.OrderData:
		if nvi.namedbls[pi].(*orderthumb.OrderData) != nil {
			nvi.namedbls[pi].(*orderthumb.OrderData).Close()
		}
	default:
		panic(toolfunc.FileStackError(16) + ":error type:" + reflect.TypeOf(nvi.namedbls[pi]).Name())
	}
	var val, valtype []byte
	var nameidsm *orderthumb.OrderData
	var nameidsf *orderdata.OrderData
	var namidf *IdsFile
	if breset {
		val, _, nameidsm, nameidsf, namidf, _, _, valtype = nvi.odb.valsIndexLoad(nvi.namels[pi], nvi.condls[pi], nvi.valuels[pi], nil, false)
	} else {
		val, _, nameidsm, nameidsf, namidf, _, _, valtype = nvi.odb.valsIndexLoad(nvi.namels[pi], nvi.condls[pi], nvi.valuels[pi], nvi.curvaluels[pi], false)
	}

	var valuedb interface{}
	if nameidsm != nil {
		valuedb = nameidsm
	} else if namidf != nil {
		valuedb = namidf
	} else {
		valuedb = nameidsf
	}
	nvi.namedbls[pi] = valuedb
	nvi.curvaluels[pi] = val
	nvi.valtypels[pi] = valtype
}

func (nvi *NameValIndex) Next() bool {
	return toolfunc.MultiplicationCombinationNext(nvi)
}

type Iterator struct {
	odb                 *OrderIndex
	names               []string
	containindexlist    []interface{}
	containindexlastkey sync.Map
	excludeindexlist    []interface{}
	ind_name            sync.Map
	ind_excludename     sync.Map
	allowlosecount      int
	newtoold            bool
	containcnt          int
	excludecnt          int
	seekfromid          uint64
	valnamels           []string
	needSeekFromId      uint64
	lockIdsValsMu       bool
	sentenceIdBitSize   int
	sentenceIndex       int
}

func NewIterator(newtoold bool, odb *OrderIndex, names []string, lockIdsValsMu bool) *Iterator {
	ido := &Iterator{newtoold: newtoold, odb: odb, names: names, sentenceIdBitSize: 0, sentenceIndex: -1}
	valnamels := []string{}
	for _, ctn := range names {
		if strings.IndexAny(ctn, "><=-") == -1 {
		} else if strings.IndexAny(ctn, "><=") != -1 {
			valnamels = append(valnamels, ctn)
		}
	}
	if len(valnamels) > 0 {
		if len(valnamels) > 16 {
			return nil
		}
	}
	valnamels = []string{}

	if lockIdsValsMu == true {
		ido.lockIdsValsMu = lockIdsValsMu
		odb.idsMu.Lock()
		odb.valsMu.Lock()
	}

	//fmt.Println("and names:", names)
	uniname := make(map[string]int8, 0)
	for _, ctn := range names {
		if strings.IndexAny(ctn, "><=-") == -1 {
			_, bctn := uniname[ctn]
			if bctn == false {
				uniname[ctn] = 0
				ido.addContainEqualIndex(ctn)
				ido.containcnt += 1
			}
		} else if strings.IndexAny(ctn, "><=") != -1 {
			valnamels = append(valnamels, ctn)
		}
	}
	if len(valnamels) > 0 {
		ido.containcnt += 1
		ido.valnamels = valnamels
		ido.addValueContainIndex(odb, valnamels)
	}

	for _, exd := range names {
		if len(exd) > 0 && exd[0] == '-' {
			_, bctn := uniname[exd[1:]]
			if bctn == false {
				uniname[exd[1:]] = 0
				ido.addExcludeEqualIndex(exd[1:])
				ido.excludecnt += 1
			}
		}
	}
	if newtoold == false {
		ido.seekfromid = 0
	} else {
		ido.seekfromid = ^uint64(0)
	}
	return ido
}

func (ido *Iterator) setSentenceIndex(sentenceIdBitSize, sentenceIndex int) {
	ido.sentenceIdBitSize = sentenceIdBitSize
	ido.sentenceIndex = sentenceIndex
	return
}

// if have object id.it can find object's sentence
func (ido *Iterator) SetSeekFrom(fromid uint64) bool {
	ido.seekfromid = fromid
	ido.needSeekFromId = 0
	return true
}

func (ido *Iterator) addContainEqualIndex(indexname string) bool {
	memdb, ofdb, nidsf := ido.odb.idsIndexLoad(indexname)
	ido.ind_name.Store(len(ido.containindexlist), indexname)
	if ofdb != nil {
		ido.containindexlist = append(ido.containindexlist, ofdb)
	} else if nidsf != nil {
		ido.containindexlist = append(ido.containindexlist, nidsf)
	} else {
		if memdb == nil {
			log.Println("Iterator addContainEqualIndex nil error:", indexname)
		}
		ido.containindexlist = append(ido.containindexlist, memdb)
	}
	return true
}

func (ido *Iterator) addValueContainIndex(odb *OrderIndex, valnamels []string) bool {
	nvi := &NameValIndex{odb: odb}
	uniname := make(map[string]int8, 0)
	for _, indexname := range valnamels {
		pos1 := strings.IndexAny(indexname, "><=")
		pos2 := strings.IndexAny(indexname, "0123456789")
		pos3 := strings.Index(indexname, "<")
		pos4 := strings.LastIndex(indexname, "<")
		pos5 := strings.Index(indexname, ">")
		pos6 := strings.LastIndex(indexname, ">")
		var name, cond, value string
		if pos3 != -1 && pos4 != -1 && pos3 != pos4 {
			name = indexname[pos3+1 : pos4]
			cond = "<<"
			value = indexname[:pos3] + "," + indexname[pos4+1:]
		} else if pos5 != -1 && pos6 != -1 && pos5 != pos6 {
			name = indexname[pos5+1 : pos6]
			cond = ">>"
			value = indexname[:pos5] + "," + indexname[pos6+1:]
		} else if pos1 != -1 && pos2 != -1 && pos1 < pos2 && pos1 < len(indexname) && pos2 < len(indexname) {
			name = indexname[:pos1]
			cond = indexname[pos1:pos2]
			value = indexname[pos2:]
		} else {
			continue
		}
		_, boname := uniname[name]
		if boname == false {
			uniname[name] = 0
			val, valcount, nameidsm, nameidsf, nidsf, _, _, valtype := ido.odb.valsIndexLoad(name, cond, value, nil, false)
			var namedb interface{}
			if nameidsm != nil {
				namedb = nameidsm
			} else if nidsf != nil {
				namedb = nidsf
			} else {
				namedb = nameidsf
			}
			nvi.namels = append(nvi.namels, name)
			nvi.condls = append(nvi.condls, cond)
			nvi.valuels = append(nvi.valuels, value)
			nvi.curvaluels = append(nvi.curvaluels, val)
			nvi.namedbls = append(nvi.namedbls, namedb)
			nvi.vallsindex = append(nvi.vallsindex, 0)
			nvi.vallscount = append(nvi.vallscount, valcount)
			nvi.valtypels = append(nvi.valtypels, valtype)
		}
	}
	ido.ind_name.Store(len(ido.containindexlist), "~namevalueindex")
	ido.containindexlist = append(ido.containindexlist, nvi)
	return true
}

func (ido *Iterator) addExcludeEqualIndex(indexname string) bool {
	memdb, ofdb, idsf := ido.odb.idsIndexLoad(indexname)
	ido.ind_excludename.Store(len(ido.excludeindexlist), indexname)
	if ofdb != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, ofdb)
	} else if idsf != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, idsf)
	} else {
		ido.excludeindexlist = append(ido.excludeindexlist, memdb)
	}
	return true
}

func (ido *Iterator) indexReset(indexdb interface{}) bool {
	switch indexdb.(type) {
	case *IdsFile:
		indexdb.(*IdsFile).Reset()
	case *orderdata.OrderData:
	case *orderthumb.OrderData:
	case *NameValIndex:
		for i := 0; i < len(indexdb.(*NameValIndex).namedbls); i++ {
			switch indexdb.(*NameValIndex).namedbls[i].(type) {
			case *IdsFile:
				indexdb.(*NameValIndex).namedbls[i].(*IdsFile).Reset()
			case *orderdata.OrderData:
			case *orderthumb.OrderData:
			case *NameValIndex:
			default:
				panic(toolfunc.FileStackError(16) + ":error type" + reflect.TypeOf(indexdb.(*NameValIndex).namedbls[i]).Name())
			}
		}
	default:
		panic(toolfunc.FileStackError(16) + ":error type:" + reflect.TypeOf(indexdb).Name())
	}
	return true
}

func (ido *Iterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := ido.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

// func any(bls []bool, b, c bool) bool {
// 	for i := 0; i < len(bls); i++ {
// 		if bls[i] == b {
// 			return c
// 		}
// 	}
// 	return !c
// }

func (ido *Iterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	defer func() {
		if r := recover(); r != nil {
			log.Println("error", r, "indexNextId error:", indexdb, ido.containindexlist, curkey, zerokeycnt)
			panic(toolfunc.FileStackError(16))
		}
	}()
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *IdsFile:
		ofdb := indexdb.(*IdsFile)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		indexfdbcuridbt2 := ofdb.QuickNextKey(curkeybt)
		if indexfdbcuridbt2 == nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 <= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val2
			rngend := val1
			if curkey+1 >= rngstart && curkey+1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey+1)
				foundidcnt[curkey+1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			panic(toolfunc.FileStackError(16) + ":length error!")
		}
	case *orderdata.OrderData:
		ofdb := indexdb.(*orderdata.OrderData)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		nextbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(nextbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nextbuf, true)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 <= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val2
			rngend := val1
			if curkey+1 >= rngstart && curkey+1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey+1)
				foundidcnt[curkey+1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			panic(toolfunc.FileStackError(16) + ":length error!")
		}
	case *orderthumb.OrderData:
		ofdb := indexdb.(*orderthumb.OrderData)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		nextbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(nextbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nextbuf, true)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 <= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val2
			rngend := val1
			if curkey+1 >= rngstart && curkey+1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey+1)
				foundidcnt[curkey+1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			panic(toolfunc.FileStackError(16) + ":length error!")
		}
	case *NameValIndex:
		namevalindex := indexdb.(*NameValIndex)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		var namebsls [][]byte
		var namebls []error
		nextbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(nextbuf)
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			var curkeybtrlid uint64
			curkeybtrlid = toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt)
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) > curkeybtrlid {
				lastkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
				defer bytespool.Put(lastkeybt)
				toolfunc.BytesPutUint64(lastkeybt, ido.odb.opt.UseIDByteCnt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *IdsFile:
				if namevalindex.namedbls[i].(*IdsFile) != nil {
					namenextbs = namevalindex.namedbls[i].(*IdsFile).QuickNextKey(curkeybt)
					if namenextbs != nil {
						namenextb = nil
					}
				}
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nextbuf, true)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nextbuf, true)
				}
			default:
				log.Println(namevalindex.namedbls[i])
				panic(toolfunc.FileStackError(16) + ":error")
			}
			if namenextb == nil {
				var namenextbsrlid uint64
				namenextbsrlid = toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)
				ido.containindexlastkey.Store(namevalindex.namedbls[i], namenextbsrlid)
			} else {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], uint64(0))
				//log.Println("zerokeycnt name:", namevalindex.namels[i], curkeybt)
				zerokeycnt += 1
			}
			namebsls = append(namebsls, namenextbs)
			namebls = append(namebls, namenextb)
			if ido.allowlosecount == 0 && namenextb == nil {
				if toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)-1 > toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt) {
					toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)-1)
				}
			}
		}

		for i := 0; i < len(namebls); i++ {
			if namebls[i] != nil {
				_, bl := foundidcnt[0]
				if bl {
					foundidcnt[0] += 1
				} else {
					foundidcnt[0] = 1
				}
			}
		}

		for i := 0; i < len(namebsls); i++ {
			if len(namebsls[i]) != ido.odb.opt.UseIDByteCnt {
				continue
			}
			_, bl := foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)]
			if bl {
				foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)] += 1
			} else {
				foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)] = 1
			}
		}
		return foundidcnt

	}
	foundidcnt[0] = 1
	return foundidcnt
}

func (ido *Iterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	defer func() {
		if r := recover(); r != nil {
			log.Println("error", r, "indexPreviousId error:", indexdb, ido.containindexlist, curkey, zerokeycnt)
			panic(toolfunc.FileStackError(16))
		}
	}()
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *IdsFile:
		ofdb := indexdb.(*IdsFile)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		indexfdbcuridbt2 := ofdb.QuickPreviousKey(curkeybt)
		if indexfdbcuridbt2 == nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 >= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val1
			rngend := val2
			if curkey-1 >= rngstart && curkey-1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey-1)
				foundidcnt[curkey-1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			log.Println("indexfdbcuridbt2 length error", indexfdbcuridbt2, ofdb.idlen, ofdb.prevcurpos, curkeybt, curkey, ofdb.idsctt)
			panic(toolfunc.FileStackError(16) + ":length error!")
		}
	case *orderdata.OrderData:
		ofdb := indexdb.(*orderdata.OrderData)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		prebuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(prebuf)
		indexfdbcuridbt2, bnextok := ofdb.PreviousKey(curkeybt, prebuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 >= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val1
			rngend := val2
			if curkey-1 >= rngstart && curkey-1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey-1)
				foundidcnt[curkey-1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			panic(toolfunc.FileStackError(16) + ":length error!")
		}
	case *orderthumb.OrderData:
		ofdb := indexdb.(*orderthumb.OrderData)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		prebuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(prebuf)
		indexfdbcuridbt2, bnextok := ofdb.PreviousKey(curkeybt, prebuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt {
			var nextkey uint64
			nextkey = toolfunc.BytesUint64(indexfdbcuridbt2, ido.odb.opt.UseIDByteCnt)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == ido.odb.opt.UseIDByteCnt*2 {
			var val1, val2 uint64
			val1 = toolfunc.BytesUint64(indexfdbcuridbt2[:ido.odb.opt.UseIDByteCnt], ido.odb.opt.UseIDByteCnt)
			val2 = toolfunc.BytesUint64(indexfdbcuridbt2[ido.odb.opt.UseIDByteCnt:], ido.odb.opt.UseIDByteCnt)
			if val1 >= val2 {
				ido.containindexlastkey.Store(indexdb, val1)
				foundidcnt[val1] = 1
				return foundidcnt
			}
			rngstart := val1
			rngend := val2
			if curkey-1 >= rngstart && curkey-1 <= rngend {
				ido.containindexlastkey.Store(indexdb, curkey-1)
				foundidcnt[curkey-1] = 1
				return foundidcnt
			}
			foundidcnt[0] = 1
			return foundidcnt
		} else {
			log.Println("indexfdbcuridbt2 length error", indexfdbcuridbt2)
			panic(toolfunc.FileStackError(16) + ":length error!")
		}

	case *NameValIndex:
		namevalindex := indexdb.(*NameValIndex)
		curkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(curkeybt)
		toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, curkey)
		var namebsls [][]byte
		var namebls []error
		prebuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(prebuf)
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			var curkeybtrlid uint64
			curkeybtrlid = toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt)
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) < curkeybtrlid {
				lastkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
				defer bytespool.Put(lastkeybt)
				toolfunc.BytesPutUint64(lastkeybt, ido.odb.opt.UseIDByteCnt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *IdsFile:
				if namevalindex.namedbls[i].(*IdsFile) != nil {
					namenextbs = namevalindex.namedbls[i].(*IdsFile).QuickPreviousKey(curkeybt)
					if namenextbs != nil {
						namenextb = nil
					}
				}
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, prebuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, prebuf)
				}
			default:
				log.Println(namevalindex.namedbls[i])
				panic(toolfunc.FileStackError(16) + ":error")
			}
			if namenextb == nil {
				var namenextbsrlid uint64
				namenextbsrlid = toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)
				ido.containindexlastkey.Store(namevalindex.namedbls[i], namenextbsrlid)
			} else {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], uint64(0))
				zerokeycnt += 1
			}
			namebsls = append(namebsls, namenextbs)
			namebls = append(namebls, namenextb)
			if ido.allowlosecount == 0 && namenextb == nil {
				if toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)+1 < toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt) {
					toolfunc.BytesPutUint64(curkeybt, ido.odb.opt.UseIDByteCnt, toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt)+1)
				}
			}
		}

		for i := 0; i < len(namebls); i++ {
			if namebls[i] != nil {
				_, bl := foundidcnt[0]
				if bl {
					foundidcnt[0] += 1
				} else {
					foundidcnt[0] = 1
				}
			}
		}

		for i := 0; i < len(namebsls); i++ {
			if len(namebsls[i]) != ido.odb.opt.UseIDByteCnt {
				continue
			}
			_, bl := foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)]
			if bl {
				foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)] += 1
			} else {
				foundidcnt[toolfunc.BytesUint64(namebsls[i], ido.odb.opt.UseIDByteCnt)] = 1
			}
		}
		return foundidcnt
	}
	foundidcnt[0] = 1
	return foundidcnt
}

func (ido *Iterator) ExcludeSeek(key uint64) bool {
	for _, exinddb := range ido.excludeindexlist {
		ido.indexReset(exinddb)
		fndidcnt := ido.indexNextId(exinddb, key-1, 0)
		//fmt.Println("exclude fndidcnt:", fndidcnt)
		if havezerokey(fndidcnt) == false && len(fndidcnt) == 1 {
			for fndkey, _ := range fndidcnt {
				if fndkey == key {
					return true
				}
			}
		}
	}
	return false
}

func IntIndex(valls []int, val int) int {
	for i := 0; i < len(valls); i++ {
		if valls[i] == val {
			return i
		}
	}
	return -1
}

func (ido *Iterator) Reset() bool {
	for ctnindj := 0; ctnindj < len(ido.containindexlist); ctnindj++ {
		indexdb := ido.containindexlist[ctnindj]
		ido.indexReset(indexdb)
	}
	for excindj := 0; excindj < len(ido.excludeindexlist); excindj++ {
		indexdb := ido.excludeindexlist[excindj]
		ido.indexReset(indexdb)
	}
	ido.containindexlastkey.Range(func(key, val interface{}) bool {
		ido.containindexlastkey.Delete(key)
		return true
	})
	return true
}

func (ido *Iterator) SetAllowLoseCount(losecnt int) bool {
	ido.allowlosecount = losecnt
	return true
}

func havezerokey(fndidcnt map[uint64]int) bool {
	for key, _ := range fndidcnt {
		if key == 0 {
			return true
		}
	}
	return false
}

func nonezeromaxcnt(fndidcnt map[uint64]int) (minkey, maxkey, maxcntkey uint64, maxcnt, othercnt, zerocnt int) {
	minkey = ^uint64(0)
	for key, cnt := range fndidcnt {
		if key == 0 {
			zerocnt += cnt
			othercnt += cnt
			continue
		}
		if key < minkey {
			minkey = key
		}
		if key > maxkey {
			maxkey = key
		}
		if cnt > maxcnt {
			if maxcnt > 0 {
				othercnt += maxcnt
			}
			maxcntkey = key
			maxcnt = cnt
		} else {
			othercnt += cnt
		}
	}
	return minkey, maxkey, maxcntkey, maxcnt, othercnt, zerocnt
}

func nextlosecntmaxkey(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	if keys[0] == 0 {
		curcnt = fndidcnt[0]
	}
	if curcnt > lostcnt {
		return 0
	}
	for i := len(keys) - 1; i >= 0; i-- {
		if curcnt+fndidcnt[keys[i]] > lostcnt {
			if keys[i] > 0 {
				if len(fndidcnt) > 1 {
					return keys[i] - 1
				} else {
					return keys[i]
				}
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[keys[i]]
		}
	}
	return 0
}

func LoseCntMaxkeyForNext(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	if keys[0] == 0 {
		curcnt = fndidcnt[0]
	}
	if curcnt > lostcnt {
		return 0
	}
	for i := len(keys) - 1; i >= 0; i-- {
		if curcnt+fndidcnt[keys[i]] > lostcnt {
			if keys[i] > 0 {
				return keys[i] - 1
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[keys[i]]
		}
	}
	return 0
}

func LoseCntMaxkeyForPrevious(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	for i := 0; i < len(keys); i += 1 {
		if curcnt+fndidcnt[keys[i]] > lostcnt {
			if keys[i] > 0 {
				return keys[i] + 1
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[keys[i]]
		}
	}
	return 0
}

func prevlosecntmaxkey(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	for _, id := range keys {
		if curcnt+fndidcnt[id] > lostcnt {
			if id > 0 {
				if len(fndidcnt) > 1 {
					return id + 1
				} else {
					return id
				}
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[id]
		}
	}
	return 0
}

func getzerocnt(fndidcnt map[uint64]int) (cnt int) {
	cnt, bl := fndidcnt[uint64(0)]
	if bl {
		return cnt
	}
	return 0
}

func (ido *Iterator) nextId(curkey uint64) (foundid uint64) {
	bneedseekid := false
	startt := time.Now()
	for true {
		idcntmap := make(map[uint64]int, 0)
		//fmt.Println("nextid start")
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]
			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey > curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := ido.indexNextId(indexdb, curkey, getzerocnt(idcntmap))
			var maxid uint64
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > maxid {
					maxid = fickey
				}
			}
			if getzerocnt(idcntmap) > ido.allowlosecount {
				break
			}
			if ido.allowlosecount == 0 {
				if maxid > 0 && curkey < maxid-1 {
					curkey = maxid - 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.ExcludeSeek(maxcntkey) {
				if bneedseekid {
					ido.needSeekFromId = maxcntkey - 1
				}
				return maxcntkey
			}
		}

		if time.Since(startt) >= 16*time.Second {
			startt = time.Now()
			log.Println("previousid error it is runging too long time", curkey, ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		}

		if zerocnt <= ido.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmkey > 0 {
				curkey = losecntmkey
				continue
			}
		}

		bnext := false
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]
			switch indexdb.(type) {
			case *NameValIndex:
				//log.Println("namevalindex next:")
				bnext = indexdb.(*NameValIndex).Next()
				break
			}
		}
		if bnext {
			ido.Reset()
			ido.needSeekFromId = 0
			curkey = 0 //ido.seekfromid
			bneedseekid = true
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *Iterator) previousId(curkey uint64) (foundid uint64) {
	bvalnext := false
	startt := time.Now()
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]

			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey < curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := ido.indexPreviousId(indexdb, curkey, getzerocnt(idcntmap))
			var minid uint64 = ^uint64(0)
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > 0 && fickey < minid {
					minid = fickey
				}
			}
			if getzerocnt(idcntmap) > ido.allowlosecount {
				break
			}
			if ido.allowlosecount == 0 {
				if curkey > minid+1 {
					curkey = minid + 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("prev idcntmap", curkey, ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.ExcludeSeek(maxcntkey) {
				if bvalnext {
					ido.needSeekFromId = maxcntkey + 1
				}
				return maxcntkey
			}
		}

		if time.Since(startt) >= 16*time.Second {
			startt = time.Now()
			log.Println("previousid error it is runging too long time", curkey, ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		}

		if zerocnt <= ido.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmaxkey > 0 {
				curkey = losecntmaxkey
				//log.Println("losecntmaxkey:", losecntmaxkey, curkey)
				continue
			}
		}
		bnext := false
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]
			switch indexdb.(type) {
			case *NameValIndex:
				bnext = indexdb.(*NameValIndex).Next()
				break
			}
		}
		if bnext {
			ido.Reset()
			ido.needSeekFromId = 0
			bvalnext = true
			curkey = ^uint64(0) //ido.seekfromid
			//log.Println("bnext true:", curkey)
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *Iterator) ParentClose() bool {
	ido.Close()
	ido.odb.Close()
	return true
}

func (ido *Iterator) Close() bool {
	for ind := 0; ind < len(ido.containindexlist); ind += 1 {
		indexname2, _ := ido.ind_name.Load(ind)
		indexname := indexname2.(string)
		switch ido.containindexlist[ind].(type) {
		case *IdsFile:
			ido.odb.idsIndexUnload(indexname, nil, nil, ido.containindexlist[ind].(*IdsFile))
		case *orderdata.OrderData:
			ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*orderdata.OrderData), nil)
		case *orderthumb.OrderData:
			ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*orderthumb.OrderData), nil, nil)
		case *NameValIndex:
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).namedbls); i++ {
				indexname := ido.containindexlist[ind].(*NameValIndex).namels[i]
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *IdsFile:
					ido.odb.idsIndexUnload(indexname, nil, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*IdsFile))
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData), nil)
				case *orderthumb.OrderData:
					ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil, nil)
				default:
					//p(ido.containindexlist[ind].(*NameValIndex).namedbls[i])
					//panic(toolfunc.FileStackError(16) + ":error")
				}
			}
		}
	}
	for ind := 0; ind < len(ido.excludeindexlist); ind += 1 {
		indexname2, _ := ido.ind_excludename.Load(ind)
		indexname := indexname2.(string)
		switch ido.excludeindexlist[ind].(type) {
		case *IdsFile:
			ido.odb.idsIndexUnload(indexname, nil, nil, ido.excludeindexlist[ind].(*IdsFile))
		case *orderdata.OrderData:
			ido.odb.idsIndexUnload(indexname, nil, ido.excludeindexlist[ind].(*orderdata.OrderData), nil)
		case *orderthumb.OrderData:
			//ido.odb.idsIndexUnload(indexname, ido.excludeindexlist[ind].(*orderthumb.OrderData), nil)
			ido.odb.idsIndexUnload(indexname, ido.excludeindexlist[ind].(*orderthumb.OrderData), nil, nil)
		case *NameValIndex:
			for i := 0; i < len(ido.excludeindexlist[ind].(*NameValIndex).namedbls); i++ {
				var indexname string
				indexname = ido.excludeindexlist[ind].(*NameValIndex).namels[i]
				switch ido.excludeindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *IdsFile:
					ido.odb.idsIndexUnload(indexname, nil, nil, ido.excludeindexlist[ind].(*NameValIndex).namedbls[i].(*IdsFile))
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.excludeindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData), nil)
				case *orderthumb.OrderData:
					//ido.odb.idsIndexUnload(indexname, ido.excludeindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil)
					ido.odb.idsIndexUnload(indexname, ido.excludeindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil, nil)
				default:
					log.Println("unknow type:", reflect.TypeOf(ido.excludeindexlist[ind].(*NameValIndex).namedbls[i]).Name())
					//p(ido.excludeindexlist[ind].(*NameValIndex).namedbls[i])
					//panic(toolfunc.FileStackError(16) + ":error")
				}
			}
		}
	}

	if ido.lockIdsValsMu == true {
		ido.odb.valsMu.Unlock()
		ido.odb.idsMu.Unlock()
		ido.lockIdsValsMu = false
	}

	return true
}

func (ido *Iterator) Next() bool {
	if ido.sentenceIndex < 0 {
		if ido.newtoold == false {
			foundid := ido.nextId(ido.seekfromid)
			if foundid == 0 || ido.seekfromid == foundid {
				return false
			}
			ido.seekfromid = foundid
		} else {
			foundid := ido.previousId(ido.seekfromid)
			if foundid == 0 || ido.seekfromid == foundid {
				return false
			}
			ido.seekfromid = foundid
		}
		return true
	} else {
		if ido.newtoold == false {
		reNext:
			foundid := ido.nextId(ido.seekfromid)
			if foundid == 0 || ido.seekfromid == foundid {
				return false
			}
			ido.seekfromid = foundid
			if foundid&uint64((1<<ido.sentenceIdBitSize)-1) == uint64(ido.sentenceIndex) {

			} else {
				goto reNext
			}
		} else {
		rePre:
			foundid := ido.previousId(ido.seekfromid)
			if foundid == 0 || ido.seekfromid == foundid {
				return false
			}
			ido.seekfromid = foundid
			if foundid&uint64((1<<ido.sentenceIdBitSize)-1) == uint64(ido.sentenceIndex) {

			} else {
				goto rePre
			}
		}
		return true
	}
}

func (ido *Iterator) GetId() uint64 {
	return ido.seekfromid
}

type ObjectIterator struct {
	idols               []*Iterator
	objectbitsize       int
	sentenceidnexbitlen int
	seekfromid          uint64
	newtoold            bool
	allowlosecount      int
	containindexlastkey sync.Map
	odb                 *OrderIndex
	lockIdsValsMu       bool
}

func NewObjectIterator(objectbitsize int, odb *OrderIndex, newtoold bool, losecnt int, lockIdsValsMu bool) *ObjectIterator {
	oit := &ObjectIterator{objectbitsize: objectbitsize, odb: odb, newtoold: newtoold, allowlosecount: losecnt}

	if lockIdsValsMu == true {
		oit.lockIdsValsMu = lockIdsValsMu
		odb.idsMu.Lock()
		odb.valsMu.Lock()
	}

	if newtoold == false {
		oit.seekfromid = 0
	} else {
		oit.seekfromid = ^uint64(0)
	}
	return oit
}

func (oit *ObjectIterator) SetSeekFrom(fromid uint64) bool {
	oit.seekfromid = fromid
	return true
}

func (oit *ObjectIterator) add(ido *Iterator) bool {
	oit.idols = append(oit.idols, ido)
	return true
}

func (oit *ObjectIterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := oit.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func (oit *ObjectIterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *Iterator:
		if indexdb.(*Iterator).Next() {
			nextkey := indexdb.(*Iterator).GetId() >> (oit.odb.opt.UseIDByteCnt*8 - oit.objectbitsize)
			oit.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else {
			foundidcnt[0] = 1
			return foundidcnt
		}
	default:
		panic(toolfunc.FileStackError(16) + ":unsupport iterator")
	}
	foundidcnt[0] = 1
	return foundidcnt
}

func (oit *ObjectIterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *Iterator:
		if indexdb.(*Iterator).Next() {
			nextkey := indexdb.(*Iterator).GetId() >> (oit.odb.opt.UseIDByteCnt*8 - oit.objectbitsize)
			oit.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else {
			foundidcnt[0] = 1
			return foundidcnt
		}
	default:
		panic(toolfunc.FileStackError(16) + ":unsupport iterator")
	}
	foundidcnt[0] = 1
	return foundidcnt
}
func (oit *ObjectIterator) Reset() bool {
	for _, ido := range oit.idols {
		ido.Reset()
	}
	return true
}
func (oit *ObjectIterator) nextId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(oit.idols); ctnindi++ {
			indexdb := oit.idols[ctnindi]
			lastkey := oit.indexLastKey(indexdb)
			if lastkey > 0 && lastkey > curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := oit.indexNextId(indexdb, curkey, getzerocnt(idcntmap))
			var maxid uint64
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > maxid {
					maxid = fickey
				}
			}
			if getzerocnt(fndidcnt) > oit.allowlosecount {
				break
			}
			if oit.allowlosecount == 0 {
				if maxid > 0 && curkey < maxid-1 {
					curkey = maxid - 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", oit.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= oit.allowlosecount && oit.allowlosecount == othercnt && maxcnt > 0 {
			return maxcntkey
		}
		if zerocnt <= oit.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, oit.allowlosecount)
			if losecntmkey > 0 {
				curkey = losecntmkey
				continue
			}
		}

		return 0

	}
	return 0
}

func (oit *ObjectIterator) previousId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(oit.idols); ctnindi++ {
			indexdb := oit.idols[ctnindi]

			lastkey := oit.indexLastKey(indexdb)
			if lastkey > 0 && lastkey < curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := oit.indexPreviousId(indexdb, curkey, getzerocnt(idcntmap))
			var minid uint64 = ^uint64(0)
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > 0 && fickey < minid {
					minid = fickey
				}
			}
			if getzerocnt(fndidcnt) > oit.allowlosecount {
				break
			}
			if oit.allowlosecount == 0 {
				if curkey > minid+1 {
					curkey = minid + 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("prev idcntmap", oit.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= oit.allowlosecount && oit.allowlosecount == othercnt && maxcnt > 0 {
			return maxcntkey
		}
		if zerocnt <= oit.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, oit.allowlosecount)
			if losecntmaxkey > 0 {
				curkey = losecntmaxkey
				continue
			}
		}
		return 0
	}
	return 0
}

func (oit *ObjectIterator) Next() bool {
	if oit.newtoold == false {
		foundid := oit.nextId(oit.seekfromid)
		if foundid == 0 || oit.seekfromid == foundid {
			return false
		}
		oit.seekfromid = foundid
	} else {
		foundid := oit.previousId(oit.seekfromid)
		if foundid == 0 || oit.seekfromid == foundid {
			return false
		}
		oit.seekfromid = foundid
	}
	return true
}

func (oit *ObjectIterator) GetObjectId() uint64 {
	return oit.seekfromid
}

func (oit *ObjectIterator) ParentClose() bool {
	for i, ido := range oit.idols {
		if i < len(oit.idols)-1 {
			ido.Close()
		} else {
			ido.ParentClose()
		}
	}
	return true
}

func (oit *ObjectIterator) Close() bool {
	for _, ido := range oit.idols {
		ido.Close()
	}
	if oit.lockIdsValsMu == true {
		oit.odb.valsMu.Unlock()
		oit.odb.idsMu.Unlock()
		oit.lockIdsValsMu = false
	}

	return true
}
