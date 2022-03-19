package orderdataindex64

import (
	"bytespool"
	"encoding/binary"
	"errors"
	"log"
	"strings"
	"sync"

	"github.com/epowsal/orderdata"
	"github.com/epowsal/orderthumb"
)

type SearchIterator struct {
	odb                 *OrderIndex
	names               []string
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
}

func NewSearchIterator(newtoold bool, odb *OrderIndex, names []string) *SearchIterator {
	ido := &SearchIterator{newtoold: newtoold, odb: odb, names: names}
	valnamels := []string{}
	for _, ctn := range names {
		if strings.IndexAny(ctn, "><=-") == -1 {
			ido.addContainEqualIndex(ctn)
			ido.containcnt += 1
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
		if exd[0] == '-' {
			ido.addExcludeEqualIndex(exd)
			ido.excludecnt += 1
		}
	}
	if newtoold == false {
		ido.seekfromid = 0
	} else {
		ido.seekfromid = ^uint64(0)
	}
	return ido
}

//if have object id.it can find object's sentence
func (ido *SearchIterator) SetSeekFrom(fromid uint64) bool {
	ido.seekfromid = fromid
	return true
}

func (ido *SearchIterator) setSentenceIDBitSize(sentidbitsize int) bool {
	ido.sentenceidbitsize = sentidbitsize
	return true
}

func (ido *SearchIterator) addContainEqualIndex(indexname string) bool {
	memdb, ofdb := ido.odb.idsIndexLoad(indexname)
	ido.ind_name.Store(len(ido.containindexlist), indexname)
	if ofdb != nil {
		ido.containindexlist = append(ido.containindexlist, ofdb)
	} else {
		ido.containindexlist = append(ido.containindexlist, memdb)
	}
	return true
}

func (ido *SearchIterator) addValueContainIndex(odb *OrderIndex, valnamels []string) bool {
	nvi := &NameValIndex{odb: odb}
	for _, indexname := range valnamels {
		pos1 := strings.IndexAny(indexname, "><=")
		pos2 := strings.IndexAny(indexname, "0123456789")
		pos3 := strings.Index(indexname, "<")
		pos4 := strings.LastIndex(indexname, "<")
		pos5 := strings.Index(indexname, ">")
		pos6 := strings.LastIndex(indexname, ">")
		var name, cond, value string
		if pos3 != pos4 {
			name = indexname[pos3+1 : pos4]
			cond = "<<"
			value = indexname[:pos3] + "," + indexname[pos4+1:]
		} else if pos5 != pos6 {
			name = indexname[pos5+1 : pos6]
			cond = ">>"
			value = indexname[:pos5] + "," + indexname[pos6+1:]
		} else {
			name = indexname[:pos1]
			cond = indexname[pos1:pos2]
			value = indexname[pos2:]
		}
		val, valcount, nameidsm, nameidsf, validsm, validsf := ido.odb.valsIndexLoad(name, cond, value, nil, true)
		var namedb, valuedb interface{}
		if nameidsm != nil {
			namedb = nameidsm
		} else {
			namedb = nameidsf
		}
		if validsm != nil {
			valuedb = validsm
		} else {
			valuedb = validsf
		}
		nvi.namels = append(nvi.namels, name)
		nvi.condls = append(nvi.condls, cond)
		nvi.valuels = append(nvi.valuels, value)
		nvi.curvaluels = append(nvi.curvaluels, val)
		nvi.namedbls = append(nvi.namedbls, namedb)
		nvi.valuedbls = append(nvi.valuedbls, valuedb)
		nvi.vallsindex = append(nvi.vallsindex, 0)
		nvi.vallscount = append(nvi.vallscount, valcount)
	}
	ido.ind_name.Store(len(ido.containindexlist), "~namevalueindex")
	ido.containindexlist = append(ido.containindexlist, nvi)
	return true
}

func (ido *SearchIterator) addExcludeEqualIndex(indexname string) bool {
	memdb, ofdb := ido.odb.idsIndexLoad(indexname)
	if ofdb != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, ofdb)
	} else {
		ido.excludeindexlist = append(ido.excludeindexlist, memdb)
	}
	return true
}

func (ido *SearchIterator) indexReset(indexdb interface{}) bool {
	switch indexdb.(type) {
	case *orderdata.OrderData:
	case *orderthumb.OrderData:
	case *NameValIndex:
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
	case *orderdata.OrderData:
		ofdb := indexdb.(*orderdata.OrderData)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		nxbuf := bytespool.Get(8)
		defer bytespool.Put(nxbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nxbuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == 8 {
			nextkey := binary.BigEndian.Uint64(indexfdbcuridbt2)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == 16 {
			val1 := binary.BigEndian.Uint64(indexfdbcuridbt2[:8])
			val2 := binary.BigEndian.Uint64(indexfdbcuridbt2[8:])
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
			panic("length error!")
		}
	case *orderthumb.OrderData:
		ofdb := indexdb.(*orderthumb.OrderData)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		nxbuf := bytespool.Get(8)
		defer bytespool.Put(nxbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nxbuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == 8 {
			nextkey := binary.BigEndian.Uint64(indexfdbcuridbt2)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == 16 {
			val1 := binary.BigEndian.Uint64(indexfdbcuridbt2[:8])
			val2 := binary.BigEndian.Uint64(indexfdbcuridbt2[8:])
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
			panic("length error!")
		}
	case *NameValIndex:
		namevalindex := indexdb.(*NameValIndex)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		var namebsls [][]byte
		var namebls []error
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) > binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			nxbuf := bytespool.Get(8)
		defer bytespool.Put(nxbuf)
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nxbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nxbuf)
				}
			default:
				p(namevalindex.valuedbls[i])
				panic("error")
			}
			if namenextb == nil {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], binary.BigEndian.Uint64(namenextbs))
			} else {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], uint64(0))
				zerokeycnt += 1
			}
			namebsls = append(namebsls, namenextbs)
			namebls = append(namebls, namenextb)
			if ido.allowlosecount == 0 && namenextb == nil {
				if binary.BigEndian.Uint64(namenextbs)-1 > binary.BigEndian.Uint64(curkeybt) {
					binary.BigEndian.PutUint64(curkeybt, binary.BigEndian.Uint64(namenextbs)-1)
				}
			}
		}

		var valbsls [][]byte
		var valbls []error
		for i := 0; i < len(namevalindex.valuedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.valuedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) > binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				valbsls = append(valbsls, lastkeybt)
				valbls = append(valbls, nil)
				continue
			}
			nxbuf := bytespool.Get(8)
			defer bytespool.Put(nxbuf)
			var valnextbs []byte
			var valnextb error = errors.New("error")
			switch namevalindex.valuedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.valuedbls[i].(*orderthumb.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nxbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.valuedbls[i].(*orderdata.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nxbuf)
				}
			default:
				p(namevalindex.valuedbls[i])
				panic("error")
			}
			if valnextb == nil {
				ido.containindexlastkey.Store(namevalindex.valuedbls[i], binary.BigEndian.Uint64(valnextbs))
			} else {
				ido.containindexlastkey.Store(namevalindex.valuedbls[i], uint64(0))
				zerokeycnt += 1
			}
			valbsls = append(valbsls, valnextbs)
			valbls = append(valbls, valnextb)
			if ido.allowlosecount == 0 && valnextb == nil {
				if binary.BigEndian.Uint64(valnextbs)-1 > binary.BigEndian.Uint64(curkeybt) {
					binary.BigEndian.PutUint64(curkeybt, binary.BigEndian.Uint64(valnextbs)-1)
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
		for i := 0; i < len(valbls); i++ {
			if valbls[i] != nil {
				_, bl := foundidcnt[0]
				if bl {
					foundidcnt[0] += 1
				} else {
					foundidcnt[0] = 1
				}
			}
		}

		for i := 0; i < len(namebsls); i++ {
			if len(namebsls[i]) != 8 {
				continue
			}
			_, bl := foundidcnt[binary.BigEndian.Uint64(namebsls[i])]
			if bl {
				foundidcnt[binary.BigEndian.Uint64(namebsls[i])] += 1
			} else {
				foundidcnt[binary.BigEndian.Uint64(namebsls[i])] = 1
			}
		}
		for i := 0; i < len(valbsls); i++ {
			if len(valbsls[i]) != 8 {
				continue
			}
			_, bl := foundidcnt[binary.BigEndian.Uint64(valbsls[i])]
			if bl {
				foundidcnt[binary.BigEndian.Uint64(valbsls[i])] += 1
			} else {
				foundidcnt[binary.BigEndian.Uint64(valbsls[i])] = 1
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
	case *orderdata.OrderData:
		ofdb := indexdb.(*orderdata.OrderData)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		prebuf := bytespool.Get(8)
		defer bytespool.Put(prebuf)
		indexfdbcuridbt2, bnextok := ofdb.PreviousKey(curkeybt, prebuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == 8 {
			nextkey := binary.BigEndian.Uint64(indexfdbcuridbt2)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == 16 {
			val1 := binary.BigEndian.Uint64(indexfdbcuridbt2[:8])
			val2 := binary.BigEndian.Uint64(indexfdbcuridbt2[8:])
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
			panic("length error!")
		}
	case *orderthumb.OrderData:
		ofdb := indexdb.(*orderthumb.OrderData)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		prebuf := bytespool.Get(8)
		defer bytespool.Put(prebuf)
		indexfdbcuridbt2, bnextok := ofdb.PreviousKey(curkeybt, prebuf)
		if bnextok != nil {
			foundidcnt[0] = 1
			return foundidcnt
		}
		if len(indexfdbcuridbt2) == 8 {
			nextkey := binary.BigEndian.Uint64(indexfdbcuridbt2)
			ido.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else if len(indexfdbcuridbt2) == 16 {
			val1 := binary.BigEndian.Uint64(indexfdbcuridbt2[:8])
			val2 := binary.BigEndian.Uint64(indexfdbcuridbt2[8:])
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
			panic("length error!")
		}

	case *NameValIndex:
		namevalindex := indexdb.(*NameValIndex)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)

		var namebsls [][]byte
		var namebls []error
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) < binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			bbuf := bytespool.Get(8)
			defer bytespool.Put(bbuf)
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, bbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, bbuf)
				}
			default:
				p(namevalindex.valuedbls[i])
				panic("error")
			}
			if namenextb == nil {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], binary.BigEndian.Uint64(namenextbs))
			} else {
				ido.containindexlastkey.Store(namevalindex.namedbls[i], uint64(0))
				zerokeycnt += 1
			}
			namebsls = append(namebsls, namenextbs)
			namebls = append(namebls, namenextb)
			if ido.allowlosecount == 0 && namenextb == nil {
				if binary.BigEndian.Uint64(namenextbs)+1 < binary.BigEndian.Uint64(curkeybt) {
					binary.BigEndian.PutUint64(curkeybt, binary.BigEndian.Uint64(namenextbs)+1)
				}
			}
		}

		var valbsls [][]byte
		var valbls []error
		for i := 0; i < len(namevalindex.valuedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.valuedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) < binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				valbsls = append(valbsls, lastkeybt)
				valbls = append(valbls, nil)
				continue
			}
			bbuf := bytespool.Get(8)
			defer bytespool.Put(bbuf)
			var valnextbs []byte
			var valnextb error = errors.New("error")
			switch namevalindex.valuedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.valuedbls[i].(*orderthumb.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, bbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.valuedbls[i].(*orderdata.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, bbuf)
				}
			default:
				p(namevalindex.valuedbls[i])
				panic("error")
			}
			if valnextb == nil {
				ido.containindexlastkey.Store(namevalindex.valuedbls[i], binary.BigEndian.Uint64(valnextbs))
			} else {
				ido.containindexlastkey.Store(namevalindex.valuedbls[i], uint64(0))
				zerokeycnt += 1
			}
			valbsls = append(valbsls, valnextbs)
			valbls = append(valbls, valnextb)
			if ido.allowlosecount == 0 && valnextb == nil {
				if binary.BigEndian.Uint64(valnextbs)+1 < binary.BigEndian.Uint64(curkeybt) {
					binary.BigEndian.PutUint64(curkeybt, binary.BigEndian.Uint64(valnextbs)+1)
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
		for i := 0; i < len(valbls); i++ {
			if valbls[i] != nil {
				_, bl := foundidcnt[0]
				if bl {
					foundidcnt[0] += 1
				} else {
					foundidcnt[0] = 1
				}
			}
		}

		for i := 0; i < len(namebsls); i++ {
			if len(namebsls[i]) != 8 {
				continue
			}
			_, bl := foundidcnt[binary.BigEndian.Uint64(namebsls[i])]
			if bl {
				foundidcnt[binary.BigEndian.Uint64(namebsls[i])] += 1
			} else {
				foundidcnt[binary.BigEndian.Uint64(namebsls[i])] = 1
			}
		}
		for i := 0; i < len(valbsls); i++ {
			if len(valbsls[i]) != 8 {
				continue
			}
			_, bl := foundidcnt[binary.BigEndian.Uint64(valbsls[i])]
			if bl {
				foundidcnt[binary.BigEndian.Uint64(valbsls[i])] += 1
			} else {
				foundidcnt[binary.BigEndian.Uint64(valbsls[i])] = 1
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
			return true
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

func (ido *SearchIterator) nextId(curkey uint64) (foundid uint64) {
	losecntmkeypre := uint64(0)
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
				if maxid > 0 && curkey < maxid {
					curkey = maxid
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				return maxcntkey<<ido.sentenceidbitsize | (1<<ido.sentenceidbitsize - 1)
			}
		}
		if zerocnt <= ido.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmkey > 0 {
				if losecntmkeypre != 0 {
					if losecntmkeypre == losecntmkey {
						losecntmkey += 1
					}
				}
				curkey = losecntmkey<<ido.sentenceidbitsize | 0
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
			curkey = 0
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *SearchIterator) previousId(curkey uint64) (foundid uint64) {
	losecntmaxkeypre := uint64(0)
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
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
			//fmt.Println(fndidcnt, idcntmap)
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
				}
			}
			if getzerocnt(idcntmap) > ido.allowlosecount {
				break
			}
			if ido.allowlosecount == 0 {
				if curkey > minid {
					curkey = minid
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("prev idcntmap", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				return maxcntkey << ido.sentenceidbitsize
			}
		}
		if zerocnt <= ido.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmaxkey > 0 {
				if losecntmaxkeypre != 0 {
					if losecntmaxkeypre == losecntmaxkey {
						losecntmaxkey -= 1
					}
				}
				curkey = losecntmaxkey<<ido.sentenceidbitsize | (1<<ido.sentenceidbitsize - 1)
				losecntmaxkeypre = losecntmaxkey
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
			curkey = ^uint64(0)
			continue
		} else {
			return 0
		}
	}
	return 0
}

func (ido *SearchIterator) Close() bool {
	for ind, indexname := range ido.names {
		switch ido.containindexlist[ind].(type) {
		case *orderdata.OrderData:
			ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*orderdata.OrderData))
		case *orderthumb.OrderData:
			ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*orderthumb.OrderData), nil)
		case *NameValIndex:
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).namedbls); i++ {
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData))
				case *orderthumb.OrderData:
					ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil)
				}
			}
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).valuedbls); i++ {
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).valuedbls[i].(*orderdata.OrderData))
				case *orderthumb.OrderData:
					ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).valuedbls[i].(*orderthumb.OrderData), nil)
				}
			}
		}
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
