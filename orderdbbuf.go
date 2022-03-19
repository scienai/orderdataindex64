// orderindex project orderdbbuf.go
package orderdataindex64

import (
	"bytes"
	"bytespool"
	"encoding/binary"
	"errors"
	"filelock"
	"fmt"
	"math"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/epowsal/orderdata"
	"github.com/epowsal/orderthumb"
	"github.com/epowsal/toolfunc"
)

//creat by Linbo Wong 2018 2 26 iwlb@outlook.com
const (
	CompressType_Flate = iota
	CompressType_Lz4
	CompressType_Snappy
	CompressType_Zip
)

type OrderIndex struct {
	oidbpath      string
	nameids       *orderdata.OrderData
	namevalues    *orderdata.OrderData
	namevaltype   *orderdata.OrderData
	pathlockid    int64
	tempnameids   map[string][]byte
	tempnameidsmu sync.Mutex
	largeids      sync.Map
	tempnameval   map[string][]byte
	tempnamevalmu sync.Mutex
	largevals     sync.Map
	bdolargeids   int32
	bdolargevals  int32
	bdomu         sync.Mutex
	opt           *Option
	path_orderfdb map[string]*OrderDataRef //打开的在使用的ID索引
}

type OrderDataRef struct {
	count int
	db    *orderdata.OrderData
}

type Option struct {
	CompressType int
}

func DefaultOption() *Option {
	opt := &Option{CompressType: CompressType_Zip}
	return opt
}

func OpenOrderIndex(oidbpath string, opt *Option) (*OrderIndex, error) {
	if opt == nil {
		opt = DefaultOption()
	}
	oidb := &OrderIndex{oidbpath: oidbpath, opt: opt}
	oidbpath = toolfunc.ToAbsolutePath(oidbpath)
	oidb.pathlockid = filelock.Lock(oidbpath)
	if oidb.pathlockid <= 0 {
		return nil, errors.New("lock orderindex database path error")
	}
	oidb.nameids, _ = orderdata.OpenOrderData(oidbpath+"/nameids", orderdata.TextKeyOption())
	oidb.nameids.EnableAutoFlush(false)
	oidb.namevalues, _ = orderdata.OpenOrderData(oidbpath+"/namevalues", orderdata.TextKeyOption())
	oidb.namevalues.EnableAutoFlush(false)
	oidb.namevaltype, _ = orderdata.OpenOrderData(oidbpath+"/namevaltype", orderdata.TextKeyOption())
	oidb.namevaltype.EnableAutoFlush(false)
	oidb.tempnameids = make(map[string][]byte, 0)
	oidb.tempnameval = make(map[string][]byte, 0)
	if oidb.nameids == nil || oidb.namevalues == nil || oidb.namevaltype == nil {
		return nil, errors.New("database open failed")
	}
	oidb.path_orderfdb = make(map[string]*OrderDataRef, 0)
	go oidb.writeIds()
	go oidb.writeVals()
	return oidb, nil
}

func (oidb *OrderIndex) writeIds() {
	for true {
		oidb.largeids.Range(func(key, val interface{}) bool {
			rkey := append([]byte(key.(string)), 0)
			gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			defer bytespool.Put(gvbuf)
			valbts, _ := oidb.nameids.GetVal(rkey, gvbuf)
			var memdb *orderthumb.OrderData
			var iddb *orderdata.OrderData
			if len(valbts) == 1 && valbts[0] == 1 { //not memdb
				iddb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileName(key.(string)), nil)
			} else {
				op := orderthumb.ID8BytesOption()
				memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, op)
			}
			for i := 0; i < len(val.([]byte)); i += 8 {
				if memdb != nil {
					memdb.Push(val.([]byte)[i : i+8])
				} else {
					iddb.Push(val.([]byte)[i : i+8])
				}
			}
			tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			memdbbytes := memdb.ToLz4Bytes(tobuf)
			if len(memdbbytes) > 1<<oidb.nameids.Opt.Daml-4-orderdata.CompressGrow(orderdata.CompressType_Flate, oidb.nameids.Opt.Daml) {
				iddbopt := orderdata.DefaultOption()
				iddbopt.FixKeyLen = 8
				iddb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileName(key.(string)), iddbopt)
				curkey := bytespool.Get(8)[:0]
				b4buf := bytespool.Get(8)
				for true {
					nk, bn := memdb.NextKey(curkey, b4buf)
					if bn != nil {
						break
					}
					iddb.Push(nk)
					curkey = curkey[:len(nk)]
					copy(curkey, nk)
				}
				bytespool.Put(b4buf)
				bytespool.Put(curkey)
				iddb.Close()
				oidb.nameids.RemovePush(rkey, []byte{1})
			} else {
				oidb.nameids.RemovePush(rkey, memdbbytes)
			}
			bytespool.Put(tobuf)
			oidb.largeids.Delete(key)
			return true
		})
		oidb.bdomu.Lock()
		if oidb.bdolargeids > 0 {
			oidb.bdolargeids -= 1
		}
		oidb.bdomu.Unlock()
		time.Sleep(1 * time.Millisecond)
	}
}

func (oidb *OrderIndex) writeVals() {
	for true {
		oidb.largevals.Range(func(key, val interface{}) bool {
			rkey := append([]byte(key.(string)), 0)
			gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
			defer bytespool.Put(gvbuf)
			valbts, _ := oidb.namevalues.GetVal(rkey, gvbuf)
			if len(valbts) == 0 {
				rpe := oidb.namevaltype.RemovePush(rkey, val.([]byte)[:1])
				if rpe != nil {
					p("namevaltype.RemovePush error", rpe)
				}
			}
			vallen := 8
			var valdb *orderdata.OrderData
			var memdb *orderthumb.OrderData
			if val.([]byte)[0] <= 2 {
				vallen = 4
				if len(valbts) == 1 && valbts[0] == 1 {
					valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key.(string)), nil)
				} else {
					op := orderthumb.ID4BytesOption()
					memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, op)
				}
			} else {
				if len(valbts) == 1 && valbts[0] == 1 {
					valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key.(string)), nil)
				} else {
					op := orderthumb.ID8BytesOption()
					memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, op)
				}
			}
			for i := 1; i < len(val.([]byte)); i += vallen {
				if memdb != nil {
					memdb.Push(val.([]byte)[i : i+vallen])
				} else {
					valdb.Push(val.([]byte)[i : i+vallen])
				}
			}
			tobuf := bytespool.Get(2 << oidb.namevalues.Opt.Daml)
			memdbbytes := memdb.ToLz4Bytes(tobuf)
			if len(memdbbytes) > 1<<oidb.namevalues.Opt.Daml-4-orderdata.CompressGrow(orderdata.CompressType_Flate, oidb.namevalues.Opt.Daml) {
				valdbopt := orderdata.DefaultOption()
				valdbopt.FixKeyLen = 4
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key.(string)), valdbopt)
				curkey := bytespool.Get(8)[:0]
				nbuf := bytespool.Get(8)
				defer bytespool.Put(curkey)
				defer bytespool.Put(nbuf)
				for true {
					nk, bn := memdb.NextKey(curkey, nbuf)
					if bn != nil {
						break
					}
					valdb.Push(nk)
					curkey = curkey[:len(nk)]
					copy(curkey, nk)
				}
				valdb.Close()
				oidb.nameids.RemovePush(rkey, []byte{1})
			} else {
				oidb.namevalues.RemovePush(rkey, memdbbytes)
			}
			bytespool.Put(tobuf)
			oidb.largevals.Delete(key)
			return true
		})
		oidb.bdomu.Lock()
		if oidb.bdolargevals > 0 {
			oidb.bdolargevals -= 1
		}
		oidb.bdomu.Unlock()
		time.Sleep(1 * time.Millisecond)
	}
}

func (oidb *OrderIndex) Set(id uint64, wordset map[string]bool) bool {
	idbs := make([]byte, 8)
	binary.BigEndian.PutUint64(idbs, id)
	oidb.tempnameidsmu.Lock()
	for key, _ := range wordset {
		ids, bids := oidb.tempnameids[key]
		if bids {
			ids = append(ids, idbs...)
			if len(ids) >= 512 {
				for true {
					_, bl := oidb.largeids.Load(key)
					if bl == false {
						break
					}
					time.Sleep(time.Millisecond)
				}
				oidb.largeids.Store(key, ids)
				delete(oidb.tempnameids, key)
			} else {
				oidb.tempnameids[key] = ids
			}
		} else {
			ids = make([]byte, 0, 512)
			ids = append(ids, idbs...)
			oidb.tempnameids[key] = ids
		}
	}
	oidb.tempnameidsmu.Unlock()
	return true
}

func (oidb *OrderIndex) SetList(id uint64, wordlist []string) bool {
	idbs := make([]byte, 8)
	binary.BigEndian.PutUint64(idbs, id)
	oidb.tempnameidsmu.Lock()
	for _, key := range wordlist {
		ids, bids := oidb.tempnameids[key]
		if bids {
			ids = append(ids, idbs...)
			if len(ids) >= 512 {
				for true {
					_, bl := oidb.largeids.Load(key)
					if bl == false {
						break
					}
					time.Sleep(time.Millisecond)
				}
				oidb.largeids.Store(key, ids)
				delete(oidb.tempnameids, key)
			} else {
				//fmt.Println(key, ids)
				oidb.tempnameids[key] = ids
			}
		} else {
			ids = make([]byte, 0, 512)
			ids = append(ids, idbs...)
			//fmt.Println(key, ids)
			oidb.tempnameids[key] = ids
		}
	}
	oidb.tempnameidsmu.Unlock()
	return true
}

func value2Bytes(buf []byte, val interface{}) ([]byte, uint8) {
	switch val.(type) {
	case int32:
		binary.BigEndian.PutUint32(buf[:4], uint32(val.(int32)))
		return buf[:4], 0
	case uint32:
		binary.BigEndian.PutUint32(buf[:4], val.(uint32))
		return buf[:4], 1
	case float32:
		binary.BigEndian.PutUint32(buf[:4], math.Float32bits(val.(float32)))
		return buf[:4], 2
	case int64:
		binary.BigEndian.PutUint64(buf[:8], uint64(val.(int64)))
		return buf[:8], 3
	case uint64:
		binary.BigEndian.PutUint64(buf[:8], uint64(val.(int64)))
		return buf[:8], 4
	case float64:
		binary.BigEndian.PutUint64(buf[:8], math.Float64bits(val.(float64)))
		return buf[:8], 5
	default:
		panic("unsupport type " + reflect.TypeOf(val).Name())
	}
	return nil, 0
}

//value support:int32 uint64 float32 int64 uint64 float64
func (oidb *OrderIndex) SetNameValue(id uint64, name string, value interface{}) bool {
	valbs := make([]byte, 8)
	oidb.tempnamevalmu.Lock()
	valbts, valtypeid := value2Bytes(valbs, value)
	vals, bvals := oidb.tempnameval[name]
	if bvals {
		vals = append(vals, valbts...)
		if len(vals) >= 513 {
			for true {
				_, bl := oidb.largevals.Load(name)
				if bl == false {
					break
				}
				time.Sleep(time.Millisecond)
			}
			oidb.largevals.Store(name, vals)
			delete(oidb.tempnameval, name)
		} else {
			oidb.tempnameval[name] = vals
		}
	} else {
		vals = make([]byte, 1, 513)
		vals = append(vals, valbts...)
		vals[0] = valtypeid
		//fmt.Println("cu", vals)
		oidb.tempnameval[name] = vals
	}
	oidb.tempnamevalmu.Unlock()
	oidb.SetList(id, []string{name, Bytes2HumanVal(valbts, int(valtypeid))})
	return true
}

//example:name1 name2 name3 int32 name4 int64 name5 float32 name7 name8
func (oidb *OrderIndex) SetDataSentence(id uint64, namedatals []interface{}) bool {
	tempbs := make([]byte, 8)
	namels := []string{}
	lastname := ""
	oidb.tempnamevalmu.Lock()
	for _, dana := range namedatals {
		switch dana.(type) {
		case string:
			namels = append(namels, dana.(string))
			lastname = dana.(string)
		case int32, uint32, float32, int64, uint64, float64:
			valbts, valtypeid := value2Bytes(tempbs, dana)
			if len(namedatals)-1 < 0 || lastname != namels[len(namels)-1] {
				return false
			}
			name := namels[len(namels)-1]
			vals, bvals := oidb.tempnameval[name]
			if bvals {
				vals = append(vals, valbts...)
				if len(vals) >= 513 {
					for true {
						_, bl := oidb.largevals.Load(name)
						if bl == false {
							break
						}
						time.Sleep(time.Millisecond)
					}
					oidb.largevals.Store(name, vals)
					delete(oidb.tempnameval, name)
				} else {
					oidb.tempnameval[name] = vals
				}
			} else {
				vals = make([]byte, 1, 513)
				vals = append(vals, valbts...)
				vals[0] = valtypeid
				//fmt.Println("cu", vals)
				oidb.tempnameval[name] = vals
			}
			namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
		default:
			return false
		}
	}
	oidb.tempnamevalmu.Unlock()
	oidb.SetList(id, namels)
	return true
}

func (oidb *OrderIndex) DeleteDataSentence(id uint64, namedatals []interface{}) bool {
	tempbs := make([]byte, 8)
	namels := []string{}
	lastname := ""
	oidb.tempnamevalmu.Lock()
	for _, dana := range namedatals {
		switch dana.(type) {
		case string:
			namels = append(namels, dana.(string))
		case int32, uint32, float32, int64, uint64, float64:
			valbts, valtypeid := value2Bytes(tempbs, dana)
			if len(namedatals)-1 < 0 || lastname != namels[len(namels)-1] {
				return false
			}
			name := namels[len(namels)-1]
			vals, bvals := oidb.tempnameval[name]
			if bvals {
				for i := len(vals) - len(valbts); i >= 0; i -= len(valbts) {
					if bytes.Compare(vals[i:i+len(valbts)], valbts) == 0 {
						vals = append(vals[:i], vals[i+len(valbts):]...)
					}
				}
				oidb.tempnameval[name] = vals
			}
			for oidb.bdolargevals > 0 {
				time.Sleep(time.Millisecond)
			}
			rkey := append([]byte(name), 0)
			gvbuf := bytespool.Get(2 << oidb.namevalues.Opt.Daml)
			valbts, bv := oidb.namevalues.GetVal(rkey, gvbuf)
			if bv == nil {
				var memdb *orderthumb.OrderData
				if valtypeid <= 2 {
					memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
				} else {
					memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
				}
				memdb.Remove(valbts)
				tobuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
				tobs := memdb.ToLz4Bytes(tobuf)
				oidb.namevalues.RemovePush(rkey, tobs)
				bytespool.Put(tobuf)
			}
			namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
			bytespool.Put(gvbuf)
		default:
			return false
		}
	}
	oidb.tempnamevalmu.Unlock()
	oidb.DeleteList(id, namels)
	return true
}

func (oidb *OrderIndex) DeleteNameValue(id uint64, name string, value interface{}) bool {
	tempbs := make([]byte, 8)
	oidb.tempnamevalmu.Lock()
	oidb.bdolargevals = 2
	valbts, valtypeid := value2Bytes(tempbs, value)
	vals, bvals := oidb.tempnameval[name]
	if bvals {
		for i := len(vals) - len(valbts); i >= 0; i -= len(valbts) {
			if bytes.Compare(vals[i:i+len(valbts)], valbts) == 0 {
				vals = append(vals[:i], vals[i+len(valbts):]...)
			}
		}
		oidb.tempnameval[name] = vals
	}
	for oidb.bdolargevals > 0 {
		time.Sleep(time.Millisecond)
	}
	rkey := append([]byte(name), 0)
	gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
	valbts, bv := oidb.namevalues.GetVal(rkey, gvbuf)
	if bv == nil {
		var memdb *orderthumb.OrderData
		if valtypeid <= 2 {
			memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
		} else {
			memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
		}
		memdb.Remove(valbts)
		tobuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
		tobs := memdb.ToLz4Bytes(tobuf)
		oidb.namevalues.RemovePush(rkey, tobs)
		bytespool.Put(tobs)
	}
	oidb.tempnamevalmu.Unlock()
	oidb.DeleteList(id, []string{name, Bytes2HumanVal(valbts, int(valtypeid))})
	bytespool.Put(gvbuf)
	return true
}

func (oidb *OrderIndex) Delete(id uint64, wordset map[string]bool) bool {
	idbs := make([]byte, 8)
	binary.BigEndian.PutUint64(idbs, id)
	oidb.tempnameidsmu.Lock()
	oidb.bdolargeids = 2
	for key, _ := range wordset {
		rkey := append([]byte(key), 0)
		ids, bids := oidb.tempnameids[key]
		if bids {
			for i := len(ids) - 8; i >= 0; i -= 8 {
				if bytes.Compare(ids[i:i+8], idbs) == 0 {
					ids = append(ids[:i], ids[i+8:]...)
				}
			}
			oidb.tempnameids[key] = ids
		}
		for oidb.bdolargeids > 0 {
			time.Sleep(time.Millisecond)
		}
		gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
		valbts, bv := oidb.nameids.GetVal(rkey, gvbuf)
		if bv == nil {
			memdb, _ := orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			memdb.Remove(idbs)
			tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			tobs := memdb.ToLz4Bytes(tobuf)
			oidb.nameids.RemovePush(rkey, tobs)
			bytespool.Put(tobuf)
		}
		bytespool.Put(gvbuf)
	}
	oidb.tempnameidsmu.Unlock()
	return true
}

func (oidb *OrderIndex) DeleteList(id uint64, wordlist []string) bool {
	idbs := make([]byte, 8)
	binary.BigEndian.PutUint64(idbs, id)
	oidb.tempnameidsmu.Lock()
	oidb.bdolargeids = 2
	for _, key := range wordlist {
		rkey := append([]byte(key), 0)
		ids, bids := oidb.tempnameids[key]
		if bids {
			for i := len(ids) - 8; i >= 0; i -= 8 {
				if bytes.Compare(ids[i:i+8], idbs) == 0 {
					ids = append(ids[:i], ids[i+8:]...)
				}
			}
			oidb.tempnameids[key] = ids
		}
		for oidb.bdolargeids > 0 {
			time.Sleep(time.Millisecond)
		}
		gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
		valbts, bv := oidb.nameids.GetVal(rkey, gvbuf)
		if bv == nil {
			memdb, _ := orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			memdb.Remove(idbs)
			tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			tobs := memdb.ToLz4Bytes(tobuf)
			oidb.nameids.RemovePush(rkey, tobs)
			bytespool.Put(tobuf)
		}
		bytespool.Put(gvbuf)
	}
	oidb.tempnameidsmu.Unlock()
	return true
}

func (oidb *OrderIndex) idsIndexLoad(key string) (memdb *orderthumb.OrderData, fdb *orderdata.OrderData) {
	valbts, _ := oidb.nameids.GetVal(append([]byte(key), 0), nil)
	if len(valbts) == 1 && valbts[0] == 1 {
		iddbold, bold := oidb.path_orderfdb["/nameids/"+toolfunc.StdFileName(key)]
		if bold {
			iddbold.count += 1
			bytespool.Put(valbts)
			return nil, iddbold.db
		} else {
			iddb, _ := orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileName(key), nil)
			oidb.path_orderfdb["/nameids/"+toolfunc.StdFileName(key)] = &OrderDataRef{count: 1, db: iddb}
			bytespool.Put(valbts)
			return nil, iddb
		}
	} else {
		memids, _ := orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
		return memids, nil
	}
}
func (oidb *OrderIndex) idsIndexUnload(key string, memdb *orderthumb.OrderData, fdb *orderdata.OrderData) {
	if memdb != nil {
		bytespool.Put(memdb.M)
		memdb.Close()
	}
	if fdb != nil {
		path := fdb.GetPath()
		subpa := string(regexp.MustCompile("/[^/]+/[/]+$").Find([]byte(path)))
		olddbref, bold := oidb.path_orderfdb[subpa]
		if bold {
			if olddbref.count-1 == 0 {
				delete(oidb.path_orderfdb, subpa)
				fdb.Close()
			} else {
				olddbref.count -= 1
			}
		} else {
			panic("unkow error")
		}
	}
}

func HumanVal2Bytes(humanval string, valtypeid int) []byte {
	buf := make([]byte, 8)
	switch valtypeid {
	case 0:
		val2, _ := strconv.ParseInt(humanval, 10, 32)
		binary.BigEndian.PutUint32(buf, uint32(val2))
		return buf[:4]
	case 1:
		val2, _ := strconv.ParseInt(humanval, 10, 32)
		binary.BigEndian.PutUint32(buf, uint32(val2))
		return buf[:4]
	case 2:
		val2, _ := strconv.ParseFloat(humanval, 32)
		val := float32(val2)
		binary.BigEndian.PutUint32(buf[:4], math.Float32bits(val))
		return buf[:4]
	case 3:
		val2, _ := strconv.ParseInt(humanval, 10, 64)
		val := int64(val2)
		binary.BigEndian.PutUint64(buf, uint64(val))
		return buf
	case 4:
		val2, _ := strconv.ParseUint(humanval, 10, 64)
		val := uint64(val2)
		binary.BigEndian.PutUint64(buf, val)
		return buf
	case 5:
		val2, _ := strconv.ParseFloat(humanval, 64)
		val := float64(val2)
		binary.BigEndian.PutUint64(buf, math.Float64bits(val))
		return buf
	default:
		return nil
	}
	return nil
}

func Bytes2HumanVal(bts []byte, valtypeid int) string {
	switch valtypeid {
	case 0:
		return strconv.FormatInt(int64(binary.BigEndian.Uint32(bts)), 10)
	case 1:
		return strconv.FormatUint(uint64(binary.BigEndian.Uint32(bts)), 10)
	case 2:
		return strconv.FormatFloat(float64(math.Float32frombits(binary.BigEndian.Uint32(bts))), 'g', -1, 32)
	case 3:
		return strconv.FormatInt(int64(binary.BigEndian.Uint64(bts)), 10)
	case 4:
		return strconv.FormatUint(uint64(binary.BigEndian.Uint64(bts)), 10)
	case 5:
		return strconv.FormatFloat(float64(math.Float64frombits(binary.BigEndian.Uint64(bts))), 'g', -1, 64)
	default:
		return ""
	}
	return ""
}

func (oidb *OrderIndex) valsIndexLoad(name, cond, value string, curvalue []byte, bneednamedb bool) (retval []byte, valcount int, nameidsm *orderthumb.OrderData, nameidsf *orderdata.OrderData, validsm *orderthumb.OrderData, validsf *orderdata.OrderData) {
	//p("valload", name, cond, value, curvalue, bneednamedb, curvalue == nil)
	if cond == ">" || cond == ">=" || cond == "==" {
		rname := append([]byte(name), 0)
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil
		}
		if curvalue == nil {
			valbts := HumanVal2Bytes(value, int(valtype[0]))
			var nextkey []byte
			var bn error = errors.New("error")
			valcount := 0
			if valmem != nil {
				if cond == ">=" || cond == "==" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil && cond != "==" {
					nextkey, bn = valmem.NextKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				if cond != "==" {
					ck := bytespool.Get(8)
					ck = ck[:len(nextkey)]
					copy(ck, nextkey)
					nbuf2 := bytespool.Get(8)
					defer bytespool.Put(nbuf2)
					defer bytespool.Put(ck)
					for true {
						tn, btn := valmem.NextKey(ck, nbuf2)
						if btn != nil {
							break
						}
						valcount += 1
						ck = ck[:len(tn)]
						copy(ck, tn)
					}
				}
				valmem.Close()
			} else {
				if cond == ">=" || cond == "==" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil && cond != "==" {
					nextkey, bn = valordb.NextKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				if cond != "==" {
					ck := bytespool.Get(8)
					ck = ck[:len(nextkey)]
					copy(ck, nextkey)
					nbuf2 := bytespool.Get(8)
					defer bytespool.Put(nbuf2)
					for true {
						tn, btn := valordb.NextKey(ck, nbuf2)
						if btn != nil {
							break
						}
						valcount += 1
						ck = ck[:len(tn)]
						copy(ck, tn)
					}
				}
				valordb.Close()
			}
			var memdb *orderthumb.OrderData
			var fdb *orderdata.OrderData
			if bneednamedb {
				memdb, fdb = oidb.idsIndexLoad(name)
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, valcount, memdb, fdb, valdb, valfdb
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.NextKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.NextKey(curvalue, nil)
				valordb.Close()
			}
			if bn != nil {
				return nil, 0, nil, nil, nil, nil
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, 0, nil, nil, valdb, valfdb
		}
	} else if cond == "<" || cond == "<=" {
		rname := append([]byte(name), 0)
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil
		}
		if curvalue == nil {
			valbts := HumanVal2Bytes(value, int(valtype[0]))
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				if cond == "<=" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valmem.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				prebuf := bytespool.Get(8)
				defer bytespool.Put(prebuf)
				defer bytespool.Put(ck)
				for true {
					tn, btn := valmem.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valmem.Close()
			} else {
				if cond == "<=" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(ck)]
				copy(ck, nextkey)
				prebuf := bytespool.Get(8)
				defer bytespool.Put(prebuf)
				defer bytespool.Put(ck)
				for true {
					tn, btn := valordb.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valordb.Close()
			}
			var memdb *orderthumb.OrderData
			var fdb *orderdata.OrderData
			if bneednamedb {
				memdb, fdb = oidb.idsIndexLoad(name)
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, valcount, memdb, fdb, valdb, valfdb
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.PreviousKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.PreviousKey(curvalue, nil)
				valordb.Close()
			}
			if bn != nil {
				return nil, 0, nil, nil, nil, nil
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, 0, nil, nil, valdb, valfdb
		}
	} else if cond == "<<" {
		valuels := strings.Split(value, ",")
		rname := append([]byte(name), 0)
		valtype, bvt := oidb.namevaltype.GetVal(rname, nil)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil
		}
		if curvalue == nil {
			valbts := HumanVal2Bytes(valuels[0], int(valtype[0]))
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				if cond == "<<" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valmem.NextKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]))
				prebuf := bytespool.Get(8)
				defer bytespool.Put(prebuf)
				defer bytespool.Put(ck)
				for true {
					tn, btn := valmem.NextKey(ck, prebuf)
					if btn != nil {
						break
					}
					if bytes.Compare(tn, finishbs) > 0 {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valmem.Close()
			} else {
				if cond == "<<" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.NextKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]))
				prebuf := bytespool.Get(8)
				defer bytespool.Put(prebuf)
				defer bytespool.Put(ck)
				for true {
					tn, btn := valordb.NextKey(ck, prebuf)
					if btn != nil {
						break
					}
					if bytes.Compare(tn, finishbs) > 0 {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valordb.Close()
			}
			var memdb *orderthumb.OrderData
			var fdb *orderdata.OrderData
			if bneednamedb {
				memdb, fdb = oidb.idsIndexLoad(name)
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, valcount, memdb, fdb, valdb, valfdb
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.NextKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.NextKey(curvalue, nil)
				valordb.Close()
			}
			if bn != nil || bytes.Compare(nextkey, HumanVal2Bytes(valuels[1], int(valtype[0]))) > 0 {
				return nil, 0, nil, nil, nil, nil
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, 0, nil, nil, valdb, valfdb
		}
	} else if cond == ">>" {
		valuels := strings.Split(value, ",")
		rname := append([]byte(name), 0)
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(name), nil)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil
		}
		if curvalue == nil {
			valbts := HumanVal2Bytes(valuels[0], int(valtype[0]))
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				if cond == ">>" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valmem.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(ck)]
				copy(ck, nextkey)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]))
				prebuf := bytespool.Get(8)
				bytespool.Put(ck)
				bytespool.Put(prebuf)
				for true {
					tn, btn := valmem.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					if bytes.Compare(tn, finishbs) < 0 {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valmem.Close()
			} else {
				if cond == ">>" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				defer bytespool.Put(ck)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]))
				prebuf := bytespool.Get(8)
				defer bytespool.Put(prebuf)
				for true {
					tn, btn := valordb.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					if bytes.Compare(tn, finishbs) < 0 {
						break
					}
					valcount += 1
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				valordb.Close()
			}
			var memdb *orderthumb.OrderData
			var fdb *orderdata.OrderData
			if bneednamedb {
				memdb, fdb = oidb.idsIndexLoad(name)
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, valcount, memdb, fdb, valdb, valfdb
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.PreviousKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.PreviousKey(curvalue, nil)
				valordb.Close()
			}
			if bn != nil || bytes.Compare(nextkey, HumanVal2Bytes(valuels[1], int(valtype[0]))) < 0 {
				return nil, 0, nil, nil, nil, nil
			}
			valdb, valfdb := oidb.idsIndexLoad(Bytes2HumanVal(nextkey, int(valtype[0])))
			return nextkey, 0, nil, nil, valdb, valfdb
		}
	}
	return nil, 0, nil, nil, nil, nil
}

/*
可以看着单句查找ID
1:name1 name2 name3 name4
2:name1>3 name2<9 name3==999 name4 name5 name6 name7>=82883 name8<=327437  -name9 -name10 3<name11<10 10>name12>3
one sentence find
*/
func (oidb *OrderIndex) Find(names []string, newtoold bool, losecnt int) *Iterator {
	ido := NewIterator(newtoold, oidb, names)
	if ido == nil {
		return nil
	}
	if losecnt < 0 || losecnt >= len(names) {
		losecnt = 0
	}
	ido.SetAllowLoseCount(losecnt)
	return ido
}

/*
可以看着多句查找ID
1:name1 name2 name3 name4
2:name1>3 name2<9 name3==999 name4 name5 name6 name7>=82883 name8<=327437  -name9 -name10 3<name11<10 10>name12>3
multi sentence query
*/
func (oidb *OrderIndex) Query(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	oit := NewObjectIterator(objectbitsize, newtoold, losecnt)
	for _, names := range namesls {
		ido := NewIterator(newtoold, oidb, names)
		if ido == nil {
			return nil
		}
		ido.SetAllowLoseCount(0)
		oit.add(ido)
	}
	return oit
}

/*
可以看着全文查找,不分在那句
1:name1 name2 name3 name4 2:name1>3 name2<9 name3==999 name4 name5 name6 name7>=82883 name8<=327437  -name9 -name10 3<name11<10 10>name12>3
full text search
*/
func (oidb *OrderIndex) Search(names []string, newtoold bool, losecnt int, sentenceidbitsize int) *SearchIterator {
	ido := NewSearchIterator(newtoold, oidb, names)
	ido.setSentenceIDBitSize(sentenceidbitsize)
	if ido == nil {
		return nil
	}
	if losecnt < 0 || losecnt >= len(names) {
		losecnt = 0
	}
	ido.SetAllowLoseCount(losecnt)
	return ido
}

func (oidb *OrderIndex) Flush() bool {
	oidb.bdomu.Lock()
	oidb.bdolargeids = 2
	oidb.bdolargevals = 2
	oidb.bdomu.Unlock()
	oidb.tempnameidsmu.Lock()
	gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
	defer bytespool.Put(gvbuf)
	for key, val := range oidb.tempnameids {
		rkey := append([]byte(key), 0)
		valbs, _ := oidb.nameids.GetVal(rkey, gvbuf)
		var memdb *orderthumb.OrderData
		var iddb *orderdata.OrderData
		if len(valbs) == 1 && valbs[0] == 1 { //not memdb
			iddb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileName(key), nil)
		} else {
			memdb, _ = orderthumb.OpenOrderData(valbs, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
		}
		for i := 0; i < len(val); i += 8 {
			if memdb != nil {
				memdb.Push(val[i : i+8])
			} else {
				iddb.Push(val[i : i+8])
			}
		}
		mbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
		defer bytespool.Put(mbuf)
		memdbbytes := memdb.ToLz4Bytes(mbuf)
		if len(memdbbytes) > 1<<oidb.nameids.Opt.Daml-4-orderdata.CompressGrow(orderdata.CompressType_Flate, oidb.nameids.Opt.Daml) {
			iddbopt := orderdata.DefaultOption()
			iddbopt.FixKeyLen = 8
			iddb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileName(key), iddbopt)
			curkey := bytespool.Get(8)[:0]
			defer bytespool.Put(curkey)
			nxbuf := bytespool.Get(8)
			defer bytespool.Put(nxbuf)
			for true {
				nk, bn := memdb.NextKey(curkey, nxbuf)
				if bn != nil {
					break
				}
				iddb.Push(nk)
				curkey = curkey[:len(nk)]
				copy(curkey, nk)
			}
			iddb.Close()
			oidb.nameids.RemovePush(rkey, []byte{1})
		} else {
			oidb.nameids.RemovePush(rkey, memdbbytes)
		}
		delete(oidb.tempnameids, key)
	}
	oidb.tempnameidsmu.Unlock()
	oidb.tempnamevalmu.Lock()
	for key, val := range oidb.tempnameval {
		rkey := append([]byte(key), 0)
		valbts, _ := oidb.namevalues.GetVal(rkey, nil)
		if len(valbts) == 0 {
			rpe := oidb.namevaltype.RemovePush(rkey, val[:1])
			if rpe != nil {
				p("namevaltype.RemovePush error", rpe)
			}
		}
		vallen := 8
		var valdb *orderdata.OrderData
		var memdb *orderthumb.OrderData
		if val[0] <= 2 {
			vallen = 4
			if len(valbts) == 1 && valbts[0] == 1 {
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key), nil)
			} else {
				memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valbts) == 1 && valbts[0] == 1 {
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key), nil)
			} else {
				memdb, _ = orderthumb.OpenOrderData(valbts, orderthumb.CompressType_Lz4, orderthumb.ID8BytesOption())
			}
		}
		for i := 1; i < len(val); i += vallen {
			//fmt.Println("valrealpush", val[i:i+vallen])
			memdb.Push(val[i : i+vallen])
		}
		mbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
		defer bytespool.Put(mbuf)
		memdbbytes := memdb.ToLz4Bytes(mbuf)
		if len(memdbbytes) > 1<<oidb.namevalues.Opt.Daml-4-orderdata.CompressGrow(orderdata.CompressType_Flate, oidb.namevalues.Opt.Daml) {
			valdbopt := orderdata.DefaultOption()
			valdbopt.FixKeyLen = 4
			valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileName(key), valdbopt)
			curkey := bytespool.Get(8)[:0]
			defer bytespool.Put(curkey)
			ckbuf := bytespool.Get(8)
			defer bytespool.Put(ckbuf)
			for true {
				nk, bn := memdb.NextKey(curkey, ckbuf)
				if bn != nil {
					break
				}
				valdb.Push(nk)
				curkey = curkey[:len(nk)]
				copy(curkey, nk)
			}
			valdb.Close()
			oidb.nameids.RemovePush(rkey, []byte{1})
		} else {
			oidb.namevalues.RemovePush(rkey, memdbbytes)
		}
		delete(oidb.tempnameval, key)
	}
	oidb.tempnamevalmu.Unlock()
	for oidb.bdolargeids > 0 || oidb.bdolargevals > 0 {
		time.Sleep(time.Millisecond)
	}
	oidb.nameids.Flush()
	oidb.namevalues.Flush()
	oidb.namevaltype.Flush()
	return true
}

func (oidb *OrderIndex) CanClose() bool {
	if len(oidb.path_orderfdb) == 0 {
		return true
	}
	return false
}

func (oidb *OrderIndex) Close() {
	oidb.Flush()
	oidb.nameids.Close()
	oidb.namevalues.Close()
	oidb.namevaltype.Close()
	filelock.Unlock(oidb.pathlockid)
}

func Clear(orderindexpath string) error {
	os.RemoveAll(orderindexpath)
	return nil
}

func P() string {
	_, file, line, _ := runtime.Caller(1)
	return fmt.Sprintf("%s %d:", file[strings.LastIndexAny(file, "/\\")+1:], line)
}

func p(ps ...interface{}) {
	toolfunc.Print(ps...)
}

func l(ps ...interface{}) {
	toolfunc.Log(ps...)
}
