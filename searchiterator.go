package orderdataindex64

import (
	"bytespool"
	"errors"
	"log"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/scienai/toolfunc"

	"github.com/scienai/orderdata"
	"github.com/scienai/orderthumb"
)

type SearchIterator struct {
	odb                 *OrderIndex
	names               []string
	ctnnames            []string
	containindexlist    []interface{}
	containindexlastkey sync.Map
	excludeindexlist    []interface{}
	ind_name            sync.Map
	allowlosecount      int
	newtoold            bool
	containcnt          int
	excludecnt          int
	seekfromid          uint64
	sentenceidbitsize   int
	lockIdsValsMu       bool
	TimeOutSec          int
}

func NewSearchIterator(newtoold bool, odb *OrderIndex, names []string, LockIdsValsMu bool) *SearchIterator {
	ido := &SearchIterator{newtoold: newtoold, odb: odb, names: names}

	if LockIdsValsMu == true {
		ido.lockIdsValsMu = true
		odb.idsMu.Lock()
		odb.valsMu.Lock()
	}

	valnamels := []string{}
	uniname := make(map[string]int8, 0)
	for _, ctn := range names {
		if strings.IndexAny(ctn, "><=-") == -1 {
			_, bctn := uniname[ctn]
			if bctn == false {
				uniname[ctn] = 0
				ido.addContainEqualIndex(ctn)
				ido.containcnt += 1
				ido.ctnnames = append(ido.ctnnames, ctn)
			}
		} else if strings.IndexAny(ctn, "><=") != -1 {
			valnamels = append(valnamels, ctn)

		}
	}
	if len(valnamels) > 0 {
		if len(valnamels) > 16 {
			return nil
		}
		ido.containcnt += 1
		ido.addValueContainIndex(odb, valnamels)
	}

	for _, exd := range names {
		if len(exd) > 0 && exd[0] == '-' {
			_, bctn := uniname[exd]
			if bctn == false {
				uniname[exd] = 0
				ido.addExcludeEqualIndex(exd)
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

// if have object id.it can find object's sentence
func (ido *SearchIterator) SetSeekFrom(fromid uint64) bool {
	ido.seekfromid = fromid
	return true
}

func (ido *SearchIterator) setSentenceIDBitSize(sentidbitsize int) bool {
	ido.sentenceidbitsize = sentidbitsize
	return true
}

func (ido *SearchIterator) addContainEqualIndex(indexname string) bool {
	memdb, ofdb, nidsf := ido.odb.idsIndexLoad(indexname)
	ido.ind_name.Store(len(ido.containindexlist), indexname)
	if ofdb != nil {
		ido.containindexlist = append(ido.containindexlist, ofdb)
	} else if nidsf != nil {
		ido.containindexlist = append(ido.containindexlist, nidsf)
	} else {
		ido.containindexlist = append(ido.containindexlist, memdb)
	}
	return true
}

func (ido *SearchIterator) addValueContainIndex(odb *OrderIndex, valnamels []string) bool {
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
		_, buniname := uniname[name]
		if buniname == false {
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

func (ido *SearchIterator) addExcludeEqualIndex(indexname string) bool {
	memdb, ofdb, nidsf := ido.odb.idsIndexLoad(indexname)
	if ofdb != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, ofdb)
	} else if nidsf != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, nidsf)
	} else {
		ido.excludeindexlist = append(ido.excludeindexlist, memdb)
	}
	return true
}

func (ido *SearchIterator) indexReset(indexdb interface{}) bool {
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

func (ido *SearchIterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := ido.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func (ido *SearchIterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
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
		nxbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(nxbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nxbuf, true)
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
		nxbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(nxbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nxbuf, true)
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
			nxbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
			defer bytespool.Put(nxbuf)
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
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nxbuf, true)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nxbuf, true)
				}
			default:
				panic(toolfunc.FileStackError(16) + ":error type:" + reflect.TypeOf(namevalindex.namedbls[i]).Name())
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

func (ido *SearchIterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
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
			log.Println("indexfdbcuridbt2 length error", indexfdbcuridbt2)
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
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) < toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt) {
				lastkeybt := bytespool.Get(ido.odb.opt.UseIDByteCnt)
				defer bytespool.Put(lastkeybt)
				toolfunc.BytesPutUint64(lastkeybt, ido.odb.opt.UseIDByteCnt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			bbuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
			defer bytespool.Put(bbuf)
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
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, bbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, bbuf)
				}
			default:
				log.Println(namevalindex.namedbls[i])
				panic(toolfunc.FileStackError(16) + ":error")
			}
			if namenextb == nil {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], toolfunc.BytesUint64(namenextbs, ido.odb.opt.UseIDByteCnt))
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

func (ido *SearchIterator) Seek(key uint64) bool {
	for _, exinddb := range ido.excludeindexlist {
		ido.indexReset(exinddb)
		fndidcnt := ido.indexNextId(exinddb, key-1, 0)
		if havezerokey(fndidcnt) == false && len(fndidcnt) == 1 {
			for fndkey, _ := range fndidcnt {
				if fndkey>>ido.sentenceidbitsize == key {
					return true
				}
			}
		}
	}
	return false
}

func (ido *SearchIterator) Reset() bool {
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

func (ido *SearchIterator) SetAllowLoseCount(losecnt int) bool {
	ido.allowlosecount = losecnt
	return true
}

var dddn int

func (ido *SearchIterator) nextId(curkey uint64) (foundid uint64) {
	losecntmkeypre := uint64(0)
	start := time.Now()
	for true {
		idcntmap := make(map[uint64]int, 0)
		//fmt.Println("nextid start")
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]
			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey > curkey {
				_, bl := idcntmap[lastkey>>ido.sentenceidbitsize]
				if bl {
					idcntmap[lastkey>>ido.sentenceidbitsize] += 1
				} else {
					idcntmap[lastkey>>ido.sentenceidbitsize] = 1
				}
				continue
			}
			fndidcnt := ido.indexNextId(indexdb, curkey, getzerocnt(idcntmap))
			var maxid uint64
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey>>ido.sentenceidbitsize]
				if bl {
					idcntmap[fickey>>ido.sentenceidbitsize] += ficval
				} else {
					idcntmap[fickey>>ido.sentenceidbitsize] = ficval
				}
				if fickey > maxid {
					maxid = (fickey>>ido.sentenceidbitsize)<<ido.sentenceidbitsize | 0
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
		dddn += 1
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				//fmt.Println("nextid found id:", dddn, maxcntkey<<ido.sentenceidbitsize|(1<<ido.sentenceidbitsize-1))
				return maxcntkey<<ido.sentenceidbitsize | (1<<ido.sentenceidbitsize - 1)
			}
		}

		if ido.TimeOutSec > 0 && time.Since(start) > time.Duration(ido.TimeOutSec)*time.Second {
			return 0
		}

		if time.Since(start) > 16*time.Second {
			start = time.Now()
			log.Println("error  nextId func is runging too long time", losecntmkeypre, curkey, ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		}

		if zerocnt <= ido.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmkey > 0 {
				if losecntmkeypre != 0 {
					if losecntmkeypre == losecntmkey {
						losecntmkey += 1
					}
				}
				curkey = losecntmkey<<ido.sentenceidbitsize | (1<<ido.sentenceidbitsize - 1)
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
			curkey = 0 //ido.seekfromid
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *SearchIterator) previousId(curkey uint64) (foundid uint64) {
	losecntmaxkeypre := uint64(0)
	//log.Println("curkey:", curkey)
	start := time.Now()
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			//log.Println("ctnindi:", ctnindi)
			indexdb := ido.containindexlist[ctnindi]

			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey < curkey {
				_, bl := idcntmap[lastkey>>ido.sentenceidbitsize]
				if bl {
					idcntmap[lastkey>>ido.sentenceidbitsize] += 1
				} else {
					idcntmap[lastkey>>ido.sentenceidbitsize] = 1
				}
				continue
			}
			fndidcnt := ido.indexPreviousId(indexdb, curkey, getzerocnt(idcntmap))
			//log.Println("ctnindi", ctnindi, "fndidcnt", fndidcnt, "curkey", curkey)
			var minid uint64 = ^uint64(0)
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey>>ido.sentenceidbitsize]
				if bl {
					idcntmap[fickey>>ido.sentenceidbitsize] += ficval
				} else {
					idcntmap[fickey>>ido.sentenceidbitsize] = ficval
				}
				if fickey > 0 && fickey < minid {
					minid = (fickey>>ido.sentenceidbitsize)<<ido.sentenceidbitsize | (1<<ido.sentenceidbitsize - 1)
					//log.Println("minid", minid, "fickey", fickey, "ficval", ficval)
				}
			}
			//log.Println("minid:", minid)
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
		//log.Println("allowlosecount", ido.allowlosecount, "maxcntkey", maxcntkey, "maxcnt", maxcnt, "othercnt", othercnt, "zerocnt", zerocnt, "idcntmap", idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				return maxcntkey << ido.sentenceidbitsize
			}
		}
		if ido.TimeOutSec > 0 && time.Since(start) > time.Duration(ido.TimeOutSec)*time.Second {
			return 0
		}

		if time.Since(start) > 16*time.Second {
			log.Println(toolfunc.FileStack(4))
			start = time.Now()
			log.Println("error previousId func is runging too long time", losecntmaxkeypre, curkey, ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		}

		if zerocnt <= ido.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmaxkey > 0 {
				//log.Println("losecntmaxkey:", losecntmaxkey)
				if losecntmaxkeypre != 0 {
					if losecntmaxkeypre == losecntmaxkey {
						log.Println(toolfunc.FileStack(4))
						losecntmaxkey -= 1
					}
				}
				curkey = losecntmaxkey<<ido.sentenceidbitsize | 0
				losecntmaxkeypre = losecntmaxkey
				//log.Println("losecntmaxkey:", losecntmaxkey, curkey, losecntmaxkeypre)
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
			curkey = ^uint64(0) //ido.seekfromid
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *SearchIterator) Close() bool {
	for ind, _ := range ido.containindexlist {
		switch ido.containindexlist[ind].(type) {
		case *IdsFile:
			indexname := ido.ctnnames[ind]
			ido.odb.idsIndexUnload(indexname, nil, nil, ido.containindexlist[ind].(*IdsFile))
		case *orderdata.OrderData:
			indexname := ido.ctnnames[ind]
			ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*orderdata.OrderData), nil)
		case *orderthumb.OrderData:
			indexname := ido.ctnnames[ind]
			ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*orderthumb.OrderData), nil, nil)
		case *NameValIndex:
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).namedbls); i++ {
				var indexname string
				//indexname = ido.containindexlist[ind].(*NameValIndex).namels[i]
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *IdsFile:
					ido.odb.idsIndexUnload(indexname, nil, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*IdsFile))
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData), nil)
				case *orderthumb.OrderData:
					ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil, nil)
				default:
					log.Println("unknow type:", reflect.TypeOf(ido.containindexlist[ind].(*NameValIndex).namedbls[i]).Name())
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

func (ido *SearchIterator) Next() bool {
	if ido.newtoold == false {
		foundid := ido.nextId(ido.seekfromid)
		if foundid == 0 || ido.seekfromid == foundid {
			return false
		}
		ido.seekfromid = foundid
	} else {
		ido.seekfromid = (ido.seekfromid >> ido.sentenceidbitsize) << ido.sentenceidbitsize
		foundid := ido.previousId(ido.seekfromid)
		if foundid == 0 || ido.seekfromid == foundid {
			return false
		}
		ido.seekfromid = foundid
	}
	return true
}

func (ido *SearchIterator) GetId() uint64 {
	return ido.seekfromid
}
