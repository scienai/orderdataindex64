// idorder project memdborder.go
package orderdataindex64

import (
	"bytespool"
	"errors"
	"log"
	"reflect"
	"strings"
	"sync"

	"github.com/scienai/toolfunc"

	"github.com/scienai/orderdata"
	"github.com/scienai/orderthumb"
)

type OrIterator struct {
	odb                 *OrderIndex
	names               []string
	orindexlist         []interface{}
	containindexlastkey sync.Map
	ind_name            sync.Map
	newtoold            bool
	excludecnt          int
	seekfromid          uint64
	allowlosecount      int
	lockIdsValsMu       bool
}

func NewOrIterator(newtoold bool, odb *OrderIndex, names []string, lockIdsValsMu bool) *OrIterator {
	ido := &OrIterator{newtoold: newtoold, odb: odb, names: names}

	if lockIdsValsMu == true {
		ido.lockIdsValsMu = lockIdsValsMu
		odb.idsMu.Lock()
		odb.valsMu.Lock()
	}

	//fmt.Println("or names", names)
	uniname := make(map[string]int8, 0)
	for _, ctn := range names {
		if strings.IndexAny(ctn, "><=") == -1 {
			ctn = strings.Trim(ctn, " \r\n\t")
			if ctn == "" {
				continue
			}
			if ctn[0] == '-' {
				ctn = ctn[1:]
			}
			_, bctn := uniname[ctn]
			if bctn == false {
				uniname[ctn] = 0
				ido.addOrEqualIndex(ctn)
			}
		} else {
			panic(toolfunc.FileStackError(16) + ":error")
		}
	}
	ido.allowlosecount = len(names) - 1
	if newtoold == false {
		ido.seekfromid = 0
	} else {
		ido.seekfromid = ^uint64(0)
	}
	return ido
}

// if have object id.it can find object's sentence
func (ido *OrIterator) SetSeekFrom(fromid uint64) bool {
	ido.seekfromid = fromid
	return true
}

func (ido *OrIterator) addOrEqualIndex(indexname string) bool {
	memdb, ofdb, nidsf := ido.odb.idsIndexLoad(indexname)
	ido.ind_name.Store(len(ido.orindexlist), indexname)
	if ofdb != nil {
		ido.orindexlist = append(ido.orindexlist, ofdb)
	} else if nidsf != nil {
		ido.orindexlist = append(ido.orindexlist, nidsf)
	} else {
		ido.orindexlist = append(ido.orindexlist, memdb)
	}
	return true
}

func (ido *OrIterator) indexReset(indexdb interface{}) bool {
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

func (ido *OrIterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := ido.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func (ido *OrIterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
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
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) > toolfunc.BytesUint64(curkeybt, ido.odb.opt.UseIDByteCnt) {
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
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nextbuf, true)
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

func (ido *OrIterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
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
		prebuf := bytespool.Get(ido.odb.opt.UseIDByteCnt)
		defer bytespool.Put(prebuf)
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

func (ido *OrIterator) Reset() bool {
	for ctnindj := 0; ctnindj < len(ido.orindexlist); ctnindj++ {
		indexdb := ido.orindexlist[ctnindj]
		ido.indexReset(indexdb)
	}
	ido.containindexlastkey.Range(func(key, val interface{}) bool {
		ido.containindexlastkey.Delete(key)
		return true
	})
	return true
}

func (ido *OrIterator) SetAllowLoseCount(losecnt int) bool {
	ido.allowlosecount = losecnt
	return true
}

func (ido *OrIterator) nextId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		//fmt.Println("nextid start")
		for ctnindi := 0; ctnindi < len(ido.orindexlist); ctnindi++ {
			indexdb := ido.orindexlist[ctnindi]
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
		minkey, _, _, _, _, _ := nonezeromaxcnt(idcntmap)
		if minkey != 0 {
			return minkey
		} else {
			return 0
		}
	}
	return 0
}

func (ido *OrIterator) previousId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(ido.orindexlist); ctnindi++ {
			indexdb := ido.orindexlist[ctnindi]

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
		_, maxkey, _, _, _, _ := nonezeromaxcnt(idcntmap)
		if maxkey != 0 {
			return maxkey
		} else {
			return 0
		}
	}
	return 0
}

func (ido *OrIterator) ParentClose() bool {
	ido.Close()
	ido.odb.Close()
	return true
}

func (ido *OrIterator) Close() bool {
	for ind := 0; ind < len(ido.orindexlist); ind += 1 {
		indexname2, _ := ido.ind_name.Load(ind)
		indexname := indexname2.(string)
		switch ido.orindexlist[ind].(type) {
		case *IdsFile:
			ido.odb.idsIndexUnload(indexname, nil, nil, ido.orindexlist[ind].(*IdsFile))
		case *orderdata.OrderData:
			ido.odb.idsIndexUnload(indexname, nil, ido.orindexlist[ind].(*orderdata.OrderData), nil)
		case *orderthumb.OrderData:
			//ido.odb.idsIndexUnload(indexname, ido.orindexlist[ind].(*orderthumb.OrderData), nil)
			ido.orindexlist[ind].(*orderthumb.OrderData).Close()
		case *NameValIndex:
			for i := 0; i < len(ido.orindexlist[ind].(*NameValIndex).namedbls); i++ {
				var indexname string
				indexname = ido.orindexlist[ind].(*NameValIndex).namels[i]
				switch ido.orindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *IdsFile:
					ido.odb.idsIndexUnload(indexname, nil, nil, ido.orindexlist[ind].(*NameValIndex).namedbls[i].(*IdsFile))
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.orindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData), nil)
				case *orderthumb.OrderData:
					ido.orindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData).Close()
				default:
					log.Println("unknow type:", reflect.TypeOf(ido.orindexlist[ind].(*NameValIndex).namedbls[i]).Name())
					panic(toolfunc.FileStackError(16) + ":error")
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

func (ido *OrIterator) Next() bool {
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
}

func (ido *OrIterator) GetId() uint64 {
	return ido.seekfromid
}
