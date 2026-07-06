// orderindex project orderdbbuf.go
package orderdataindex64

import (
	"bytes"
	"bytespool"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"math"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"strings"
	"stringspool"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scienai/orderdata"
	"github.com/scienai/orderthumb"
	"github.com/scienai/toolfunc"
)

var tempnameidsvalpool *sync.Pool
var tempnamevalvalpool *sync.Pool

func init() {
	tempnameidsvalpool = &sync.Pool{
		New: func() interface{} {
			return &tempnameidsval{}
		},
	}
	tempnamevalvalpool = &sync.Pool{
		New: func() interface{} {
			return &tempnamevalval{}
		},
	}
}

// creat by Linbo Wong 2018 2 26 iwlb@outlook.com
const (
	CompressType_Flate = iota
	CompressType_Lz4
	CompressType_Snappy
	CompressType_Zip
)

const (
	IntervalMaxSecond = int64((uint64(1)<<63 - 1) / 1000000000)
)

var pathlockmap sync.Map

type tempnameidsval struct {
	lastmodsec int64
	val        []byte
}

type tempnamevalval struct {
	lastmodsec int64
	val        []byte
}

type OrderIndex struct {
	oidbpath      string
	nameids       *orderdata.OrderData
	namevalues    *orderdata.OrderData
	namevaltype   *orderdata.OrderData
	pathlockid    *sync.Mutex
	tempnameids   map[string]*tempnameidsval
	tempnameidsmu sync.Mutex
	largeids      sync.Map
	tempnameval   map[string]*tempnamevalval
	tempnamevalmu sync.Mutex
	largevals     sync.Map
	quitc         chan bool
	//bdolargeids   int32
	//bdolargevals  int32
	//bdomu         sync.Mutex
	opt *Option
	//path_orderfdb     map[string]*OrderDataRef //打开的在使用的ID索引
	//writeIdsQuitChan  chan int
	//writeValsQuitChan chan int
	quit_All atomic.Bool
	//writeIds_All      bool
	//writeVals_All     bool
	idsMu        sync.Mutex
	valsMu       sync.Mutex
	ignoreWordsM map[string]int8 //全局忽略索引的词语
}

type OrderDataRef struct {
	count int
	db    *orderdata.OrderData
}

type Option struct {
	CompressType      int
	IdBufSize         int //default 8byte id 4096,4byte id 2048;
	FlushInterval     int //second;如果写入量大,较长的时间可以延长SSD寿命;
	EnableAutoFlush   bool
	UseIDByteCnt      int    //default 8byte ID;can be 1 2 3 4 5 6 7 8;
	SaveNameIdsToFile int    //0 is no;1 is true;2 use key ids file replace orderdata.OrderData, id must increase by add name ;
	MemDbMaxBytes     int    //default 16kb,too large make ssd write more; it is size of orderthumb;
	UseSerialIds      int    //UseSerialIds when id increase by add name;
	FlushTempValSec   int    //default 30sec;
	AttriAndValSepStr string //default "*";
}

// 64bit option
func DefaultOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 4096, FlushInterval: 30, UseIDByteCnt: 8, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id8BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 512, FlushInterval: 30, UseIDByteCnt: 1, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id16BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 1024, FlushInterval: 30, UseIDByteCnt: 2, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id24BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 2048, FlushInterval: 30, UseIDByteCnt: 3, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id32BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 2048, FlushInterval: 30, UseIDByteCnt: 4, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id40BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 3072, FlushInterval: 30, UseIDByteCnt: 5, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id48BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 4096, FlushInterval: 30, UseIDByteCnt: 6, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id56BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 6144, FlushInterval: 30, UseIDByteCnt: 7, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func Id64BitOption() *Option {
	opt := &Option{CompressType: CompressType_Flate, IdBufSize: 8192, FlushInterval: 30, UseIDByteCnt: 8, SaveNameIdsToFile: 0, EnableAutoFlush: true, UseSerialIds: 0, FlushTempValSec: 30, AttriAndValSepStr: "*"}
	return opt
}

func IdBitsOption(idbitcnt int) *Option {
	switch idbitcnt {
	case 8:
		return Id8BitOption()
	case 16:
		return Id16BitOption()
	case 24:
		return Id24BitOption()
	case 32:
		return Id32BitOption()
	case 40:
		return Id40BitOption()
	case 48:
		return Id48BitOption()
	case 56:
		return Id56BitOption()
	case 64:
		return Id64BitOption()
	default:
		panic(toolfunc.FileStackError(16) + ":Id bit count error")
	}
}

func OpenOrderIndex(oidbpath string, opt *Option) (*OrderIndex, error) {
	if opt == nil {
		opt = DefaultOption()
	}
	if opt.FlushInterval < 1 {
		panic(toolfunc.FileStackError(16) + ":FlushInterval value error")
	}
	oidb := &OrderIndex{oidbpath: oidbpath, opt: opt}
	oidb.quitc = make(chan bool, 0)
	oidbpath = toolfunc.ToAbsolutePath(oidbpath)
	//log.Println("orderindexpath open:", oidbpath)
	hashbuf := bytespool.Get(8)
	pathlockid, _ := pathlockmap.LoadOrStore(string(toolfunc.BKDRHashBytes([]byte(oidbpath), hashbuf)), &sync.Mutex{})
	if pathlockid == nil {
		bytespool.Put(hashbuf)
		return nil, errors.New("lock orderindex database path error:" + oidbpath)
	}
	bytespool.Put(hashbuf)
	oidb.pathlockid = pathlockid.(*sync.Mutex)
	oidb.pathlockid.Lock()
	//oidb.writeIdsQuitChan = make(chan int, 0)
	//oidb.writeValsQuitChan = make(chan int, 0)
	os.MkdirAll(oidbpath+"/fkeyids/", 0666)

	fkdirfs, fkdirfse := os.ReadDir(oidb.oidbpath + "/fkeyids/")
	if fkdirfse == nil {
		filemodtls := []int64{}
		fkdirfis := []int{}
		for fkdirfi, fkdirf := range fkdirfs {
			finfo, finfoe := fkdirf.Info()
			if finfoe == nil {
				filemodtls = append(filemodtls, finfo.ModTime().Unix())
				fkdirfis = append(fkdirfis, fkdirfi)
			} else {
				panic(toolfunc.FileStackError(16) + ":" + finfoe.Error())
			}
		}

		toolfunc.QuickSort2List[int64, int](filemodtls, fkdirfis, 0, len(filemodtls)-1)
		//log.Println(oidb.oidbpath, "filemodtls", filemodtls)
		//log.Println(oidb.oidbpath, "fkdirfis", fkdirfis)
		zerobs := make([]byte, 8)
		noprobcnt := 0
		recovercnt := 0
		for i := len(fkdirfis) - 1; i >= 0; i-- {
			fkdif := fkdirfs[fkdirfis[i]]
			stmodt, stmodte := os.Stat(oidb.oidbpath + "/fkeyids/" + fkdif.Name())
			if stmodte != nil {
				continue
			}
			var ctt []byte
			var ff *os.File
			var ctte error
			var readpos int64
			var oldsize int64
			if stmodt.Size() >= 512*1024 {
				ff, ctte = os.OpenFile(oidb.oidbpath+"/fkeyids/"+fkdif.Name(), os.O_RDWR, 0666)
				if ctte != nil {
					panic(toolfunc.FileStackError(16) + ":" + oidb.oidbpath + "/fkeyids/" + fkdif.Name() + " " + ctte.Error())
				} else {
					oldsize = stmodt.Size()
					ctt = bytespool.Get(512 * 1024)
					readcnt := 512*1024 - (512*1024)%oidb.opt.UseIDByteCnt - oidb.opt.UseIDByteCnt
					if stmodt.Size()%int64(oidb.opt.UseIDByteCnt) != 0 {
						readcnt = readcnt + int(stmodt.Size()%int64(oidb.opt.UseIDByteCnt))
					}
					readpos = stmodt.Size() - int64(readcnt)
					if readpos%int64(oidb.opt.UseIDByteCnt) != 0 {
						panic(toolfunc.FileStackError(16))
					}
					ff.Seek(stmodt.Size()-int64(readcnt), os.SEEK_SET)
					ff.Read(ctt[:readcnt])
					ctt = ctt[:readcnt]
				}
			} else {
				ctt, ctte = ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + fkdif.Name())
				if ctte != nil {
					panic(toolfunc.FileStackError(16) + ":" + oidb.oidbpath + "/fkeyids/" + fkdif.Name() + " " + ctte.Error())
				}
				oldsize = int64(len(ctt))
			}
			if ctte == nil {
				bchange := false
				if len(ctt)%oidb.opt.UseIDByteCnt != 0 {
					ctt = ctt[:len(ctt)-len(ctt)%oidb.opt.UseIDByteCnt]
					bchange = true
				}
				for len(ctt)-oidb.opt.UseIDByteCnt >= 0 && bytes.Compare(ctt[len(ctt)-oidb.opt.UseIDByteCnt:], zerobs[:oidb.opt.UseIDByteCnt]) == 0 {
					ctt = ctt[:len(ctt)-oidb.opt.UseIDByteCnt]
					bchange = true
				}
				// for cpi := len(ctt) - oidb.opt.UseIDByteCnt; cpi >= 0; cpi -= oidb.opt.UseIDByteCnt {//平时不需要这个计算
				// 	if bytes.Compare(ctt[cpi:cpi+oidb.opt.UseIDByteCnt], zerobs[:oidb.opt.UseIDByteCnt]) == 0 {
				// 		ctt = append(ctt[:cpi], ctt[cpi+oidb.opt.UseIDByteCnt:]...)
				// 		bchange = true
				// 	}
				// }
				// for cpi := len(ctt) - 2*oidb.opt.UseIDByteCnt; cpi >= 0; cpi -= oidb.opt.UseIDByteCnt { //恢复算法,没用了,调试用了一下
				// 	if bytes.Compare(ctt[cpi:cpi+oidb.opt.UseIDByteCnt], ctt[len(ctt)-oidb.opt.UseIDByteCnt:]) == 0 {
				// 		ctt = ctt[:cpi+oidb.opt.UseIDByteCnt]
				// 		bchange = true
				// 		break
				// 	}
				// }
				if bchange {
					if ff != nil {
						log.Println("fkeyids error recover:", oidb.oidbpath+"/fkeyids/"+fkdif.Name(), "oldsize", oldsize, "newsize", readpos+int64(len(ctt)))
						ff.Seek(readpos, os.SEEK_SET)
						ff.Write(ctt)
						ff.Truncate(readpos + int64(len(ctt)))
						ff.Close()
						bytespool.Put(ctt)
					} else {
						log.Println("fkeyids error recover:", oidb.oidbpath+"/fkeyids/"+fkdif.Name(), "oldsize", oldsize, "newsize", len(ctt))
						ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+fkdif.Name(), ctt, 0666)
					}
					recovercnt += 1
					noprobcnt = 0
				} else {
					if ff != nil {
						ff.Close()
						bytespool.Put(ctt)
					}
					noprobcnt += 1
				}
			} else {
				panic(toolfunc.FileStackError(16) + ":" + oidbpath + " " + ctte.Error())
			}
			if noprobcnt >= 200 {
				log.Println("noprobcnt", noprobcnt, "recovercnt", recovercnt)
				break
			}
		}
		if recovercnt > 0 {
			log.Println(oidb.oidbpath, "fkeyids recover count", recovercnt)
		}
	}

	if opt.SaveNameIdsToFile == 1 {
		//needn't do something
	} else {
		var nameidserr error
		nameidopt := orderdata.TextKeyOption()
		nameidopt.EnableAutoFlush = false
		nameidopt.BidaSegSize = 60 * 1024 * 1024 * 1024
		nameidopt.ObdaSegSize = 60 * 1024 * 1024 * 1024
		nameidopt.ObdaSnapSegSize = 30 * 1024 * 1024 * 1024
		oidb.nameids, nameidserr = orderdata.OpenOrderData(oidbpath+"/nameids", nameidopt)
		if oidb.nameids == nil || nameidserr != nil {
			if nameidserr != nil {
				log.Println("open db nameids error:" + oidbpath)
				return nil, errors.New("open db error:" + nameidserr.Error() + " index database path:" + oidbpath)
			} else {
				log.Println("open db nameids error:" + oidbpath)
				return nil, errors.New("open db error index database path:" + oidbpath)
			}
		}
		if oidb.opt.MemDbMaxBytes == 0 {
			oidb.opt.MemDbMaxBytes = 16 * 1024 //1<<oidb.nameids.Opt.Daml - 4 - orderdata.CompressGrow(byte(oidb.opt.CompressType), oidb.nameids.Opt.Daml)
		} else {
			if oidb.opt.MemDbMaxBytes >= 1<<oidb.nameids.Opt.Daml-4-orderdata.CompressGrow(byte(oidb.opt.CompressType), oidb.nameids.Opt.Daml) {
				log.Println(oidbpath + ":MemDbMxBytes value error")
				panic(toolfunc.FileStackError(16) + ":MemDbMxBytes value error")
			}
		}
	}
	namevalopt := orderdata.TextKeyOption()
	namevalopt.EnableAutoFlush = false
	namevalopt.BidaSegSize = 60 * 1024 * 1024 * 1024
	namevalopt.ObdaSegSize = 60 * 1024 * 1024 * 1024
	namevalopt.ObdaSnapSegSize = 30 * 1024 * 1024 * 1024
	oidb.namevalues, _ = orderdata.OpenOrderData(oidbpath+"/namevalues", namevalopt)
	namevaltypopt := orderdata.TextKeyOption()
	namevaltypopt.EnableAutoFlush = false
	oidb.namevaltype, _ = orderdata.OpenOrderData(oidbpath+"/namevaltype", namevaltypopt)
	oidb.tempnameids = make(map[string]*tempnameidsval, 0)
	oidb.tempnameval = make(map[string]*tempnamevalval, 0)
	if oidb.opt.SaveNameIdsToFile != 1 && oidb.nameids == nil || oidb.namevalues == nil || oidb.namevaltype == nil {
		return nil, errors.New("database open failed")
	}

	ctt, ctte := ioutil.ReadFile(oidbpath + "/orderdataindex.option")
	if ctte != nil {
		optctt, optctte := json.Marshal(oidb.opt)
		if optctte == nil {
			ioutil.WriteFile(oidbpath+"/orderdataindex.option", optctt, 0666)
		} else {
			oidb.Close()
			return nil, errors.New("option save error")
		}
	} else {
		var opt2 Option
		opte := json.Unmarshal(ctt, &opt2)
		if opte == nil {
			if opt2.UseIDByteCnt != oidb.opt.UseIDByteCnt {
				return nil, errors.New("open option error")
			}
			if opt2.UseSerialIds != oidb.opt.UseSerialIds {
				return nil, errors.New("open option error")
			}
			if opt2.SaveNameIdsToFile != oidb.opt.SaveNameIdsToFile {
				return nil, errors.New("open option error")
			}
		} else {
			return nil, errors.New("old option error")
		}
	}
	if oidb.opt.FlushTempValSec <= 0 {
		oidb.opt.FlushTempValSec = 30
	}
	if oidb.opt.AttriAndValSepStr == "" {
		panic(toolfunc.FileStackError(16) + ":option AttriAndValSepStr length zero error")
	}
	//oidb.path_orderfdb = make(map[string]*OrderDataRef, 0)
	oidb.ignoreWordsM = make(map[string]int8, 0)
	go oidb.writeIds()
	go oidb.writeVals()
	go oidb.intervalFlush()
	return oidb, nil
}

func (oidb *OrderIndex) intervalFlush() {
	flushc := time.NewTicker(time.Duration(oidb.opt.FlushInterval) * time.Second)
	for true {
		bquit := false
		select {
		case <-flushc.C:
			if oidb.opt.EnableAutoFlush {
				flushc.Stop()
				oidb.Flush()
				flushc.Reset(time.Duration(oidb.opt.FlushInterval) * time.Second)
			}
		case <-oidb.quitc:
			bquit = true
			break
		}
		if bquit {
			break
		}
	}
}

func (oidb *OrderIndex) SetIgnoreList(ignoreWords []string) {
	oidb.tempnameidsmu.Lock()
	for _, word := range ignoreWords {
		oidb.ignoreWordsM[word] = 0
	}
	oidb.tempnameidsmu.Unlock()
}

func (oidb *OrderIndex) writeIds() {
	nextTempFlushT := time.Now()
	for true {
		dolargeidscnt := 0
		oidb.largeids.Range(func(key, val interface{}) bool {
			dolargeidscnt += 1
			if oidb.opt.SaveNameIdsToFile == 1 {
				oidb.idsMu.Lock()
				fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), os.O_CREATE|os.O_WRONLY, 0666)
				if fkeye == nil {
					endpos, seeke := fkey.Seek(0, os.SEEK_END)
					if seeke == nil {
						if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
							fkey.Write(val.([]byte))
						} else {
							fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
							fkey.Write(val.([]byte))
							fkey.Sync()
						}
					} else {
						log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), "seek error", seeke.Error())
					}
					fkey.Close()
				} else {
					log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), "fkeye open error", fkeye.Error())
				}
				oidb.largeids.Delete(key)
				oidb.idsMu.Unlock()
				bytespool.Put(val.([]byte))
				return true
			} else {
				gvrkey := bytespool.Gen(len(key.(string))+1, 0)
				gvrkey = append(gvrkey, []byte(key.(string))...)
				gvrkey = append(gvrkey, 0)
				gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
				oidb.idsMu.Lock()
				valbts, _ := oidb.nameids.GetVal(gvrkey, gvbuf)
				var memdb *orderthumb.OrderData
				var iddb *orderdata.OrderData
				if len(valbts) == 1 && valbts[0] == 1 { //not memdb
					if oidb.opt.SaveNameIdsToFile == 2 {
						fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), os.O_CREATE|os.O_WRONLY, 0666)
						if fkeye == nil {
							endpos, seeke := fkey.Seek(0, os.SEEK_END)
							if seeke == nil {
								if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
									fkey.Write(val.([]byte))
								} else {
									fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
									fkey.Write(val.([]byte))
									fkey.Sync()
								}
							} else {
								log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), "seek error", seeke.Error())
							}
							fkey.Close()
						} else {
							log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), "fkeye open error", fkeye.Error())
						}
						oidb.largeids.Delete(key)
						oidb.idsMu.Unlock()
						bytespool.Put(gvrkey)
						bytespool.Put(gvbuf)
						bytespool.Put(val.([]byte))
						return true
					} else {
						iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
						var iddbe error
						iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key.(string)), iddbopt)
						if iddbe != nil {
							panic(toolfunc.FileStackError(16) + ":" + fmt.Sprintf("%s %s %v", "Open db error", toolfunc.StdFileNameNoSimplify(key.(string)), iddbe))
						}
					}
				} else {
					if oidb.opt.UseSerialIds == 1 {
						val2bs := valbts
						val2 := val.([]byte)
						if len(val2bs)+len(val2) <= oidb.opt.MemDbMaxBytes {
							if len(val2)%oidb.opt.UseIDByteCnt != 0 {
								panic(toolfunc.FileStackError(16) + ":error")
							}
							val2bs = append(val2bs, val2...)
							oidb.nameids.RemovePush(gvrkey, val2bs, true)
						} else {
							if oidb.opt.SaveNameIdsToFile == 2 {
								keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
								if keyfe == nil {
									keyf.Write(val2bs)
									keyf.Write(val2)
									keyf.Close()
								}
							} else {
								iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
								os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
								var iddbe error
								iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key.(string)), iddbopt)
								if iddbe != nil {
									panic(toolfunc.FileStackError(16) + ":error")
								}
								for val2bsi := 0; val2bsi < len(val2bs); val2bsi += oidb.opt.UseIDByteCnt {
									iddb.Push(val2bs[val2bsi : val2bsi+oidb.opt.UseIDByteCnt])
								}
								iddb.Close()
							}
							oidb.nameids.RemovePush(gvrkey, []byte{1}, true)
						}
					} else {
						op := orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt)
						memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
					}
				}
				if memdb != nil {
					for i := 0; i < len(val.([]byte)); i += oidb.opt.UseIDByteCnt {
						memdb.Push(val.([]byte)[i : i+oidb.opt.UseIDByteCnt])
					}
					tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
					var memdbbytes []byte
					if oidb.opt.CompressType == CompressType_Flate {
						memdbbytes = memdb.ToFlateBytes(tobuf)
					} else if oidb.opt.CompressType == CompressType_Lz4 {
						memdbbytes = memdb.ToLz4Bytes(tobuf)
					} else if oidb.opt.CompressType == CompressType_Snappy {
						memdbbytes = memdb.ToSnappyBytes(tobuf)
					} else if oidb.opt.CompressType == CompressType_Zip {
						memdbbytes = memdb.ToZipBytes(tobuf)
					}
					if memdb.IsReachMax() || len(memdbbytes) > oidb.opt.MemDbMaxBytes {
						if oidb.opt.SaveNameIdsToFile == 2 {
							keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key.(string)), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
							if keyfe == nil {
								curkey := bytespool.Get(8)[:0]
								b4buf := bytespool.Get(8)
								for true {
									nk, bn := memdb.NextKey(curkey, b4buf, true)
									if bn != nil {
										break
									}
									keyf.Write(nk)
									curkey = curkey[:len(nk)]
									copy(curkey, nk)
								}
								keyf.Close()
								bytespool.Put(curkey)
								bytespool.Put(b4buf)
							}
						} else {
							iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
							os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
							var iddbe error
							iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key.(string)), iddbopt)
							if iddbe == nil {
								curkey := bytespool.Get(8)[:0]
								b4buf := bytespool.Get(8)
								for true {
									nk, bn := memdb.NextKey(curkey, b4buf, true)
									if bn != nil {
										break
									}
									iddb.Push(nk)
									curkey = curkey[:len(nk)]
									copy(curkey, nk)
								}
								iddb.Close()
								bytespool.Put(b4buf)
								bytespool.Put(curkey)
							} else {
								panic(toolfunc.FileStackError(16) + ":" + oidb.oidbpath + "/nameids/" + toolfunc.StdFileNameNoSimplify(key.(string)))
							}
						}
						oidb.nameids.RemovePush(gvrkey, []byte{1}, true)
					} else {
						oidb.nameids.RemovePush(gvrkey, memdbbytes, true)
					}
					memdb.Close()
					bytespool.Put(tobuf)
				} else if iddb != nil {
					for i := 0; i < len(val.([]byte)); i += oidb.opt.UseIDByteCnt {
						iddb.Push(val.([]byte)[i : i+oidb.opt.UseIDByteCnt])
					}
					iddb.Close()
				}
				oidb.largeids.Delete(key)
				oidb.idsMu.Unlock()
				bytespool.Put(gvbuf)
				bytespool.Put(gvrkey)
				bytespool.Put(val.([]byte))
			}
			return true
		})
		if dolargeidscnt == 0 && oidb.opt.FlushTempValSec >= 5 && oidb.opt.FlushTempValSec < 10800 && time.Now().After(nextTempFlushT) {
			timnowmilisec := time.Now().UnixMilli()
			forcnt := 0
			if oidb.tempnameidsmu.TryLock() {
				for key, val := range oidb.tempnameids {
					if time.Now().UnixMilli()-timnowmilisec > 2000 {
						break
					}
					forcnt += 1
					if forcnt > 10000 {
						break
					}
					if oidb.opt.SaveNameIdsToFile == 1 || oidb.opt.SaveNameIdsToFile == 2 {
						_, bl := oidb.largeids.Load(key)
						if bl == true {
							continue
						}
					}
					if timnowmilisec/1000-val.lastmodsec > int64(oidb.opt.FlushTempValSec) {
						if oidb.opt.SaveNameIdsToFile == 1 {
							oidb.idsMu.Lock()
							fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY, 0666)
							if fkeye == nil {
								endpos, seeke := fkey.Seek(0, os.SEEK_END)
								if seeke == nil {
									if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
										fkey.Write(val.val)
									} else {
										fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
										fkey.Write(val.val)
										fkey.Sync()
									}
								} else {
									log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "seek error", seeke.Error())
								}
								fkey.Close()
							} else {
								log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "fkeye open error", fkeye.Error())
							}
							delete(oidb.tempnameids, key)
							oidb.idsMu.Unlock()
							bytespool.Put(val.val)
							tempnameidsvalpool.Put(val)
							continue
						} else {
							rkey := bytespool.Gen(len(key)+1, 0)
							rkey = append(rkey, []byte(key)...)
							rkey = append(rkey, 0)
							gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
							//log.Println("flush last rkey:", rkey)
							oidb.idsMu.Lock()
							// if rkeylogf == nil {
							// 	rkeylogf, _ = os.OpenFile("flushrkey.log", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666)
							// }
							// rkeylogf.Write(rkey)
							valbs, _ := oidb.nameids.GetVal(rkey, gvbuf)
							var memdb *orderthumb.OrderData
							var iddb *orderdata.OrderData
							if len(valbs) == 1 && valbs[0] == 1 { //not memdb
								if oidb.opt.SaveNameIdsToFile == 2 {
									fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY, 0666)
									if fkeye == nil {
										endpos, seeke := fkey.Seek(0, os.SEEK_END)
										if seeke == nil {
											if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
												fkey.Write(val.val)
											} else {
												fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
												fkey.Write(val.val)
												fkey.Sync()
											}
										} else {
											log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "seek error", seeke.Error())
										}
										fkey.Close()
									} else {
										log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "fkeye open error", fkeye.Error())
									}
									delete(oidb.tempnameids, key)
									oidb.idsMu.Unlock()
									bytespool.Put(val.val)
									bytespool.Put(gvbuf)
									bytespool.Put(rkey)
									tempnameidsvalpool.Put(val)
									continue
								} else {
									iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
									var iddbe error
									iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
									if iddbe != nil {
										panic(toolfunc.FileStackError(16) + ":error")
									}
								}
							} else {
								if oidb.opt.UseSerialIds == 1 {
									if len(valbs)+len(val.val) <= oidb.opt.MemDbMaxBytes {
										if len(val.val)%oidb.opt.UseIDByteCnt != 0 {
											panic(toolfunc.FileStackError(16) + ":error")
										}
										valbs = append(valbs, val.val...)
										oidb.nameids.RemovePush(rkey, valbs, true)
									} else {
										if oidb.opt.SaveNameIdsToFile == 2 {
											keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
											if keyfe == nil {
												keyf.Write(valbs)
												keyf.Write(val.val)
												keyf.Close()
											}
										} else {
											iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
											os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
											var iddbe error
											iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
											if iddbe != nil {
												panic(toolfunc.FileStackError(16) + ":error")
											}
											for valbsi := 0; valbsi < len(valbs); valbsi += oidb.opt.UseIDByteCnt {
												iddb.Push(valbs[valbsi : valbsi+oidb.opt.UseIDByteCnt])
											}
											iddb.Close()
										}
										oidb.nameids.RemovePush(rkey, []byte{1}, true)
									}
								} else {
									memdb, _ = orderthumb.OpenOrderData(valbs, oidb.opt.CompressType, orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt))
								}
							}
							if memdb != nil {
								for i := 0; i < len(val.val); i += oidb.opt.UseIDByteCnt {
									memdb.Push(val.val[i : i+oidb.opt.UseIDByteCnt])
								}
								mbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
								var memdbbytes []byte
								if oidb.opt.CompressType == CompressType_Flate {
									memdbbytes = memdb.ToFlateBytes(mbuf)
								} else if oidb.opt.CompressType == CompressType_Lz4 {
									memdbbytes = memdb.ToLz4Bytes(mbuf)
								} else if oidb.opt.CompressType == CompressType_Snappy {
									memdbbytes = memdb.ToSnappyBytes(mbuf)
								} else if oidb.opt.CompressType == CompressType_Zip {
									memdbbytes = memdb.ToZipBytes(mbuf)
								}
								if memdb.IsReachMax() || len(memdbbytes) > oidb.opt.MemDbMaxBytes {
									if oidb.opt.SaveNameIdsToFile == 2 {
										keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
										if keyfe == nil {
											curkey := bytespool.Get(8)[:0]
											b4buf := bytespool.Get(8)
											for true {
												nk, bn := memdb.NextKey(curkey, b4buf, true)
												if bn != nil {
													break
												}
												keyf.Write(nk)
												curkey = curkey[:len(nk)]
												copy(curkey, nk)
											}
											keyf.Close()
											bytespool.Put(curkey)
											bytespool.Put(b4buf)
										}
									} else {
										iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
										os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
										var iddbe error
										iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
										if iddbe != nil {
											panic(toolfunc.FileStackError(16) + ":error")
										}
										curkey := bytespool.Get(8)[:0]
										defer bytespool.Put(curkey)
										nxbuf := bytespool.Get(8)
										defer bytespool.Put(nxbuf)
										for true {
											nk, bn := memdb.NextKey(curkey, nxbuf, true)
											if bn != nil {
												break
											}
											iddb.Push(nk)
											curkey = curkey[:len(nk)]
											copy(curkey, nk)
										}
										iddb.Close()
									}
									oidb.nameids.RemovePush(rkey, []byte{1}, true)
								} else {
									//log.Println("flush nameidsdb RemovePush", key, memdbbytes)
									oidb.nameids.RemovePush(rkey, memdbbytes, true)
								}
								bytespool.Put(mbuf)
								memdb.Close()
							} else if iddb != nil {
								for i := 0; i < len(val.val); i += oidb.opt.UseIDByteCnt {
									iddb.Push(val.val[i : i+oidb.opt.UseIDByteCnt])
								}
								iddb.Close()
							}
							delete(oidb.tempnameids, key)
							oidb.idsMu.Unlock()
							bytespool.Put(rkey)
							bytespool.Put(gvbuf)
							bytespool.Put(val.val)
							tempnameidsvalpool.Put(val)
						}
					}
				}
				oidb.tempnameidsmu.Unlock()
				nextTempFlushT = time.Now().Add(2 * time.Second)
			}
		}
		time.Sleep(1 * time.Millisecond)
		if oidb.quit_All.Load() {
			break
		}
	}
}

func (oidb *OrderIndex) writeVals() {
	nextTempFlushT := time.Now()
	for true {
		dolargevalscnt := 0
		oidb.largevals.Range(func(key, val interface{}) bool {
			dolargevalscnt += 1
			gvrkey := bytespool.Gen(len(key.(string))+1, 0)
			gvrkey = append(gvrkey, []byte(key.(string))...)
			gvrkey = append(gvrkey, 0)
			gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
			oidb.valsMu.Lock()
			valbts, _ := oidb.namevalues.GetVal(gvrkey, gvbuf)
			if len(valbts) == 0 {
				rpe := oidb.namevaltype.RemovePush(gvrkey, val.([]byte)[:1], true)
				if rpe != nil {
					log.Println("namevaltype.RemovePush error", rpe)
				}
			}
			vallen := 8
			var valdb *orderdata.OrderData
			var memdb *orderthumb.OrderData
			if val.([]byte)[0] <= 2 {
				vallen = 4
				if len(valbts) == 1 && valbts[0] == 1 {
					valdbopt := orderdata.FixKeyLenOption(4)
					var valdbe error
					valdb, valdbe = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key.(string)), valdbopt)
					if valdbe != nil {
						panic(toolfunc.FileStackError(16) + ":" + valdbe.Error())
					}
				} else {
					op := orderthumb.ID4BytesOption()
					memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
				}
			} else {
				if len(valbts) == 1 && valbts[0] == 1 {
					valdbopt := orderdata.FixKeyLenOption(8)
					var valdbe error
					valdb, valdbe = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key.(string)), valdbopt)
					if valdbe != nil {
						panic(toolfunc.FileStackError(16) + ":" + valdbe.Error())
					}
				} else {
					op := orderthumb.ID8BytesOption()
					memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
				}
			}
			if memdb != nil {
				for i := 1; i < len(val.([]byte)); i += vallen {
					memdb.Push(val.([]byte)[i : i+vallen])
				}
				tobuf := bytespool.Get(2 << oidb.namevalues.Opt.Daml)
				var memdbbytes []byte
				if oidb.opt.CompressType == CompressType_Flate {
					memdbbytes = memdb.ToFlateBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Lz4 {
					memdbbytes = memdb.ToLz4Bytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Snappy {
					memdbbytes = memdb.ToSnappyBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Zip {
					memdbbytes = memdb.ToZipBytes(tobuf)
				}
				if memdb.IsReachMax() || len(memdbbytes) > 1<<oidb.namevalues.Opt.Daml-4-orderdata.CompressGrow(byte(oidb.opt.CompressType), oidb.namevalues.Opt.Daml) {
					var valdbopt *orderdata.Option
					if vallen == 4 {
						valdbopt = orderdata.FixKeyLenOption(4)
					} else {
						valdbopt = orderdata.FixKeyLenOption(8)
					}
					os.MkdirAll(oidb.oidbpath+"/namevals/", 0666)
					var valdbe error
					valdb, valdbe = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key.(string)), valdbopt)
					if valdbe == nil {
						curkey := bytespool.Get(8)[:0]
						nbuf := bytespool.Get(8)
						for true {
							nk, bn := memdb.NextKey(curkey, nbuf, true)
							if bn != nil {
								break
							}
							valdb.Push(nk)
							curkey = curkey[:len(nk)]
							copy(curkey, nk)
						}
						valdb.Close()
						bytespool.Put(curkey)
						bytespool.Put(nbuf)
					} else {
						log.Println("orderdata open database error:", oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key.(string)))
					}
					oidb.namevalues.RemovePush(gvrkey, []byte{1}, true)
				} else {
					oidb.namevalues.RemovePush(gvrkey, memdbbytes, true)
				}
				memdb.Close()
				bytespool.Put(tobuf)
			} else if valdb != nil {
				for i := 1; i < len(val.([]byte)); i += vallen {
					valdb.Push(val.([]byte)[i : i+vallen])
				}
				valdb.Close()
			}
			oidb.largevals.Delete(key)
			oidb.valsMu.Unlock()
			bytespool.Put(gvbuf)
			bytespool.Put(gvrkey)
			bytespool.Put(val.([]byte))
			return true
		})

		if dolargevalscnt == 0 && oidb.opt.FlushTempValSec >= 5 && oidb.opt.FlushTempValSec < 10800 && time.Now().After(nextTempFlushT) {
			nowtimemilisec := time.Now().UnixMilli()
			forcnt := 0
			if oidb.tempnamevalmu.TryLock() {
				for key, val := range oidb.tempnameval {
					if time.Now().UnixMilli()-nowtimemilisec > 2000 {
						break
					}
					forcnt += 1
					if forcnt > 10000 {
						break
					}
					_, bl := oidb.largevals.Load(key)
					if bl == true {
						continue
					}
					if nowtimemilisec/1000-val.lastmodsec > int64(oidb.opt.FlushTempValSec) {
						rkey := bytespool.Gen(len(key)+1, 0)
						rkey = append(rkey, []byte(key)...)
						rkey = append(rkey, 0)
						gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
						oidb.valsMu.Lock()
						valbts, _ := oidb.namevalues.GetVal(rkey, gvbuf)
						if len(valbts) == 0 {
							rpe := oidb.namevaltype.RemovePush(rkey, val.val[:1], true)
							if rpe != nil {
								log.Println("namevaltype.RemovePush error", rpe)
							}
						}
						vallen := 8
						var valdb *orderdata.OrderData
						var memdb *orderthumb.OrderData
						if val.val[0] <= 2 {
							vallen = 4
							if len(valbts) == 1 && valbts[0] == 1 {
								iddbopt := orderdata.FixKeyLenOption(4)

								valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
							} else {

								memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, orderthumb.ID4BytesOption())
							}
						} else {
							if len(valbts) == 1 && valbts[0] == 1 {
								iddbopt := orderdata.FixKeyLenOption(8)

								valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
							} else {
								memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, orderthumb.ID8BytesOption())
							}
						}
						if memdb != nil {
							for i := 1; i < len(val.val); i += vallen {
								memdb.Push(val.val[i : i+vallen])
							}
							mbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
							var memdbbytes []byte
							if oidb.opt.CompressType == CompressType_Flate {
								memdbbytes = memdb.ToFlateBytes(mbuf)
							} else if oidb.opt.CompressType == CompressType_Lz4 {
								memdbbytes = memdb.ToLz4Bytes(mbuf)
							} else if oidb.opt.CompressType == CompressType_Snappy {
								memdbbytes = memdb.ToSnappyBytes(mbuf)
							} else if oidb.opt.CompressType == CompressType_Zip {
								memdbbytes = memdb.ToZipBytes(mbuf)
							}
							if memdb.IsReachMax() || len(memdbbytes) > 1<<oidb.namevalues.Opt.Daml-4-orderdata.CompressGrow(byte(oidb.opt.CompressType), oidb.namevalues.Opt.Daml) {
								var valdbopt *orderdata.Option
								if vallen == 4 {
									valdbopt = orderdata.FixKeyLenOption(4)
								} else {
									valdbopt = orderdata.FixKeyLenOption(8)
								}
								os.MkdirAll(oidb.oidbpath+"/namevals/", 0666)
								valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), valdbopt)
								curkey := bytespool.Get(8)[:0]
								ckbuf := bytespool.Get(8)
								for true {
									nk, bn := memdb.NextKey(curkey, ckbuf, true)
									if bn != nil {
										break
									}
									valdb.Push(nk)
									curkey = curkey[:len(nk)]
									copy(curkey, nk)
								}
								bytespool.Put(curkey)
								bytespool.Put(ckbuf)
								valdb.Close()
								//log.Println("oidb.nameids.RemovePush", rkey, 1)
								oidb.namevalues.RemovePush(rkey, []byte{1}, true)
							} else {
								//log.Println("flush namevalues removepush:", key, memdbbytes)
								oidb.namevalues.RemovePush(rkey, memdbbytes, true)
							}
							bytespool.Put(mbuf)
							memdb.Close()
						} else if valdb != nil {
							for i := 1; i < len(val.val); i += vallen {
								valdb.Push(val.val[i : i+vallen])
							}
							valdb.Close()
						}
						delete(oidb.tempnameval, key)
						oidb.valsMu.Unlock()
						bytespool.Put(rkey)
						bytespool.Put(gvbuf)
						bytespool.Put(val.val)
						tempnamevalvalpool.Put(val)
					}
				}
				oidb.tempnamevalmu.Unlock()
				nextTempFlushT = time.Now().Add(2 * time.Second)
			}
		}

		time.Sleep(1 * time.Millisecond)
		if oidb.quit_All.Load() {
			break
		}
	}
}

func (oidb *OrderIndex) Set(id uint64, wordset map[string]int) bool {
	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	oidb.tempnameidsmu.Lock()
	for key, _ := range wordset {
		_, bldkey := oidb.ignoreWordsM[key]
		if bldkey {
			continue
		}
		if key == "" {
			continue
		}
		ids, bids := oidb.tempnameids[key]
		if bids {
			if len(ids.val)+len(idbs) >= oidb.opt.IdBufSize {
				for true {
					_, bl := oidb.largeids.Load(key)
					if bl == false {
						break
					}
					time.Sleep(time.Millisecond)
				}
				oidb.largeids.Store(key, ids.val)
				ids.val = bytespool.Gen(oidb.opt.IdBufSize/4, 0)
				ids.val = append(ids.val, idbs...)
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			} else {
				if len(idbs)+len(ids.val) > cap(ids.val) {
					ids2 := bytespool.Get(cap(ids.val) * 2)
					copy(ids2, ids.val)
					ids2 = ids2[:len(ids.val)]
					bytespool.Put(ids.val)
					ids.val = ids2
				}
				ids.val = append(ids.val, idbs...)
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			}
		} else {
			ids = tempnameidsvalpool.Get().(*tempnameidsval)
			ids.val = bytespool.Gen(oidb.opt.IdBufSize/4, 0)
			ids.val = append(ids.val, idbs...)
			oidb.tempnameids[key] = ids
		}
	}
	oidb.tempnameidsmu.Unlock()
	bytespool.Put(idbs)
	return true
}

// SaveType 1 or 2 word must unique before invoke
func (oidb *OrderIndex) SetList(id uint64, wordlist []string) bool {
	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	oidb.tempnameidsmu.Lock()
	for _, key := range wordlist {
		_, bldkey := oidb.ignoreWordsM[key]
		if bldkey {
			continue
		}
		if key == "" {
			continue
		}
		ids, bids := oidb.tempnameids[key]
		if bids {
			if len(ids.val)+len(idbs) > oidb.opt.IdBufSize {
				for true {
					_, bl := oidb.largeids.Load(key)
					if bl == false {
						break
					}
					time.Sleep(time.Millisecond)
				}
				oidb.largeids.Store(key, ids.val)
				ids.val = bytespool.Gen(oidb.opt.IdBufSize/4, 0)
				ids.val = append(ids.val, idbs...)
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			} else {
				if len(idbs)+len(ids.val) > cap(ids.val) {
					ids2 := bytespool.Get(cap(ids.val) * 2)
					copy(ids2, ids.val)
					ids2 = ids2[:len(ids.val)]
					bytespool.Put(ids.val)
					ids.val = ids2
				}
				ids.val = append(ids.val, idbs...)
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			}
		} else {
			ids = tempnameidsvalpool.Get().(*tempnameidsval)
			ids.val = bytespool.Gen(oidb.opt.IdBufSize/4, 0)
			ids.val = append(ids.val, idbs...)
			oidb.tempnameids[key] = ids
		}
		//log.Println("setlist key ids:", key, ids)
	}
	oidb.tempnameidsmu.Unlock()
	bytespool.Put(idbs)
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
		panic(toolfunc.FileStackError(16) + ":unsupport type " + reflect.TypeOf(val).Name())
	}
	return nil, 0
}

// value support:int32 uint64 float32 int64 uint64 float64
func (oidb *OrderIndex) SetNameValue(id uint64, name string, value interface{}, useValAsNameIndex bool) bool {
	if name == "" {
		return false
	}
	valbs := bytespool.Get(8) //valbs must be 8 byte
	oidb.tempnamevalmu.Lock()
	valbts, valtypeid := value2Bytes(valbs, value)
	vals, bvals := oidb.tempnameval[name]
	if bvals {
		if len(vals.val)+len(valbts) > oidb.opt.IdBufSize {
			for true {
				_, bl := oidb.largevals.Load(name)
				if bl == false {
					break
				}
				time.Sleep(time.Millisecond)
			}
			oidb.largevals.Store(name, vals.val)
			valsStartSize := oidb.opt.IdBufSize
			if oidb.namevaltype.Count() > 10000 {
				valsStartSize = valsStartSize / 4
			} else if oidb.namevaltype.Count() > 1000 {
				valsStartSize = valsStartSize / 2
			}
			vals.val = bytespool.Gen(valsStartSize, 1)
			vals.val = append(vals.val, valbts...)
			vals.val[0] = valtypeid
			vals.lastmodsec = time.Now().Unix()
			oidb.tempnameval[name] = vals
		} else {
			if len(valbts)+len(vals.val) > cap(vals.val) {
				vals2 := bytespool.Get(cap(vals.val) * 2)
				copy(vals2, vals.val)
				vals2 = vals2[:len(vals.val)]
				bytespool.Put(vals.val)
				vals.val = vals2
			}
			vals.val = append(vals.val, valbts...)
			vals.lastmodsec = time.Now().Unix()
			oidb.tempnameval[name] = vals
		}
	} else {
		valsStartSize := oidb.opt.IdBufSize
		if oidb.namevaltype.Count() > 10000 {
			valsStartSize = valsStartSize / 4
		} else if oidb.namevaltype.Count() > 1000 {
			valsStartSize = valsStartSize / 2
		}
		vals = tempnamevalvalpool.Get().(*tempnamevalval)
		vals.val = bytespool.Gen(valsStartSize, 1)
		vals.val = append(vals.val, valbts...)
		vals.val[0] = valtypeid
		vals.lastmodsec = time.Now().Unix()
		oidb.tempnameval[name] = vals
	}
	oidb.tempnamevalmu.Unlock()
	//must have SetList
	if useValAsNameIndex == false {
		oidb.SetList(id, []string{name, Bytes2HumanVal(valbts, int(valtypeid))})
	}
	oidb.SetList(id, []string{name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(valbts, int(valtypeid))})
	bytespool.Put(valbs)
	return true
}

//example:name1 name2 name3 int32 name4 int64 name5 float32 name7 name8
func (oidb *OrderIndex) SetDataSentence(id uint64, namedatals []interface{}, useValAsNameIndex bool) bool {
	tempbs := bytespool.Get(8) //tempbs use for val must 8 byte
	namels := stringspool.Gen(len(namedatals), 0)
	lastname := ""
	oidb.tempnamevalmu.Lock()
	for di, dana := range namedatals {
		switch dana.(type) {
		case string:
			if dana.(string) != "" {
				bignorewd := false
				if di+1 < len(namedatals) {
					switch namedatals[di+1].(type) {
					case string:
						_, bldkey := oidb.ignoreWordsM[dana.(string)]
						if bldkey {
							bignorewd = true
						}
					}
				}
				if bignorewd == false {
					namels = append(namels, dana.(string))
					lastname = dana.(string)
				}
			}
		case int32, uint32, float32, int64, uint64, float64:
			valbts, valtypeid := value2Bytes(tempbs, dana)
			if len(namels) < 1 || lastname != namels[len(namels)-1] {
				namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
			} else {
				name := namels[len(namels)-1]
				vals, bvals := oidb.tempnameval[name]
				if bvals {
					if len(vals.val)+len(valbts) > oidb.opt.IdBufSize {
						for true {
							_, bl := oidb.largevals.Load(name)
							if bl == false {
								break
							}
							time.Sleep(time.Millisecond)
						}
						oidb.largevals.Store(name, vals.val)
						valsStartSize := oidb.opt.IdBufSize
						if oidb.namevaltype.Count() > 10000 {
							valsStartSize = valsStartSize / 4
						} else if oidb.namevaltype.Count() > 1000 {
							valsStartSize = valsStartSize / 2
						}
						vals.val = bytespool.Gen(valsStartSize, 1)
						vals.val = append(vals.val, valbts...)
						vals.val[0] = valtypeid
						vals.lastmodsec = time.Now().Unix()
						oidb.tempnameval[name] = vals
					} else {
						if len(valbts)+len(vals.val) > cap(vals.val) {
							vals2 := bytespool.Get(cap(vals.val) * 2)
							copy(vals2, vals.val)
							vals2 = vals2[:len(vals.val)]
							bytespool.Put(vals.val)
							vals.val = vals2
						}
						vals.val = append(vals.val, valbts...)
						vals.lastmodsec = time.Now().Unix()
						oidb.tempnameval[name] = vals
					}
				} else {
					valsStartSize := oidb.opt.IdBufSize
					if oidb.namevaltype.Count() > 10000 {
						valsStartSize = valsStartSize / 4
					} else if oidb.namevaltype.Count() > 1000 {
						valsStartSize = valsStartSize / 2
					}
					vals = tempnamevalvalpool.Get().(*tempnamevalval)
					vals.val = bytespool.Gen(valsStartSize, 1)
					vals.val = append(vals.val, valbts...)
					vals.val[0] = valtypeid
					vals.lastmodsec = time.Now().Unix()
					oidb.tempnameval[name] = vals
				}
				lastname := namels[len(namels)-1]
				if useValAsNameIndex == false {
					namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
				} else {
					namels = namels[:len(namels)-1]
				}
				namels = append(namels, lastname+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(valbts, int(valtypeid)))
			}
		default:
			//return false
		}
	}
	oidb.tempnamevalmu.Unlock()
	oidb.SetList(id, namels)
	bytespool.Put(tempbs)
	stringspool.Put(namels)
	return true
}

func (oidb *OrderIndex) DeleteDataSentence(id uint64, namedatals []interface{}, useValAsNameIndex bool) bool {
	tempbs := bytespool.Get(8) //tempbs use for val must 8 byte
	namels := stringspool.Gen(len(namedatals)+len(namedatals)/2, 0)
	lastname := ""

	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	indexname_cnt := make(map[string]int, 0)
	oidb.tempnameidsmu.Lock()
	for _, dana := range namedatals {
		switch dana.(type) {
		case string:
			if dana.(string) != "" {
				lastname = dana.(string)
			}
		case int32, uint32, float32, int64, uint64, float64:
			valbts, valtypeid := value2Bytes(tempbs, dana)
			if len(namels) < 1 || lastname != namels[len(namels)-1] {
			} else {
				key := namels[len(namels)-1] + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(valbts, int(valtypeid))

				ids, bids := oidb.tempnameids[key]
				if bids {
					for i := len(ids.val) - oidb.opt.UseIDByteCnt; i >= 0; i -= oidb.opt.UseIDByteCnt {
						if bytes.Compare(ids.val[i:i+oidb.opt.UseIDByteCnt], idbs) == 0 {
							ids.val = append(ids.val[:i], ids.val[i+oidb.opt.UseIDByteCnt:]...)
							//log.Println("orderdbbuf.go 698", ids, i)
						}
					}
					if len(ids.val) > 0 {
						ids.lastmodsec = time.Now().Unix()
						oidb.tempnameids[key] = ids
					} else {
						bytespool.Put(ids.val)
						tempnameidsvalpool.Put(ids)
						delete(oidb.tempnameids, key)
					}
				}

				if oidb.opt.SaveNameIdsToFile == 1 {
					oidb.idsMu.Lock()
					fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
					rlctt := toolfunc.StringReplaceByLength(fkeyctt, string(idbs), "", len(idbs), 1)
					ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), rlctt, 0666)
					oidb.idsMu.Unlock()
					indexname_cnt[key] = len(rlctt) / len(idbs)
					bytespool.Put(rlctt)
				} else {
					gvrkey := bytespool.Gen(len(key)+1, 0)
					gvrkey = append(gvrkey, []byte(key)...)
					gvrkey = append(gvrkey, 0)
					gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
					oidb.idsMu.Lock()
					valbts, _ := oidb.nameids.GetVal(gvrkey, gvbuf)
					var memdb *orderthumb.OrderData
					var iddb *orderdata.OrderData
					if len(valbts) == 1 && valbts[0] == 1 { //not memdb
						if oidb.opt.SaveNameIdsToFile == 2 {
							fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
							rmkpos := BytesQuickFindEqualAsc(fkeyctt, oidb.opt.UseIDByteCnt, idbs, 0, len(fkeyctt)/oidb.opt.UseIDByteCnt-1)
							if rmkpos != -1 {
								fkeyctt = append(fkeyctt[:rmkpos], fkeyctt[rmkpos+oidb.opt.UseIDByteCnt:]...)
								ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, 0666)
							}
							indexname_cnt[key] = len(fkeyctt) / oidb.opt.UseIDByteCnt
						} else {
							iddbopt := orderdata.FixKeyLenOption(8)
							var iddbe error
							iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
							if iddbe != nil {
								panic(toolfunc.FileStackError(16) + ":" + iddbe.Error())
							}
						}
					} else {
						if oidb.opt.UseSerialIds == 1 {
							rmkpos := BytesQuickFindEqualAsc(valbts, oidb.opt.UseIDByteCnt, idbs, 0, len(valbts)/oidb.opt.UseIDByteCnt-1)
							valbts = append(valbts[:rmkpos], valbts[rmkpos+oidb.opt.UseIDByteCnt:]...)
							oidb.nameids.RemovePush(gvrkey, valbts, true)
						} else {
							op := orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt)
							memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
						}
					}
					if memdb != nil {
						memdb.Remove(idbs)
						tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
						var tobs []byte
						if oidb.opt.CompressType == CompressType_Flate {
							tobs = memdb.ToFlateBytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Lz4 {
							tobs = memdb.ToLz4Bytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Snappy {
							tobs = memdb.ToSnappyBytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Zip {
							tobs = memdb.ToZipBytes(tobuf)
						}
						oidb.nameids.RemovePush(gvrkey, tobs, true)
						indexname_cnt[key] = int(memdb.Count())
						memdb.Close()
						bytespool.Put(tobuf)
					} else if iddb != nil {
						iddb.Remove(idbs)
						indexname_cnt[key] = int(memdb.Count())
						iddb.Close()
					}
					oidb.idsMu.Unlock()
					bytespool.Put(gvbuf)
					bytespool.Put(gvrkey)
				}
			}
		default:
			//return false
		}
	}
	oidb.tempnameidsmu.Unlock()

	oidb.tempnamevalmu.Lock()
	for di, dana := range namedatals {
		switch dana.(type) {
		case string:
			if dana.(string) != "" {
				bignorewd := false
				if di+1 < len(namedatals) {
					switch namedatals[di+1].(type) {
					case string:
						_, bldkey := oidb.ignoreWordsM[dana.(string)]
						if bldkey {
							bignorewd = true
						}
					}
				}
				if bignorewd == false {
					namels = append(namels, dana.(string))
					lastname = dana.(string)
				}
			}
		case int32, uint32, float32, int64, uint64, float64:
			valbts, valtypeid := value2Bytes(tempbs, dana)
			if len(namels) < 1 || lastname != namels[len(namels)-1] {
				namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
			} else {
				name := namels[len(namels)-1]
				vals, bvals := oidb.tempnameval[name]
				if bvals {
					for i := len(vals.val) - len(valbts); i >= 0; i -= len(valbts) {
						if bytes.Compare(vals.val[i:i+len(valbts)], valbts) == 0 {
							vals.val = append(vals.val[:i], vals.val[i+len(valbts):]...)
						}
					}
					if len(vals.val) > 1 {
						vals.lastmodsec = time.Now().Unix()
						oidb.tempnameval[name] = vals
					} else {
						bytespool.Put(vals.val)
						tempnamevalvalpool.Put(vals)
						delete(oidb.tempnameval, name)
					}
				}

				if indexname_cnt[name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(valbts, int(valtypeid))] == 0 {
					gvrkey := bytespool.Gen(len(name)+1, 0)
					gvrkey = append(gvrkey, []byte(name)...)
					gvrkey = append(gvrkey, 0)
					gvbuf := bytespool.Get(2 << oidb.namevalues.Opt.Daml)
					oidb.valsMu.Lock()
					valbts2, _ := oidb.namevalues.GetVal(gvrkey, gvbuf)
					var valdb *orderdata.OrderData
					var memdb *orderthumb.OrderData
					if valtypeid <= 2 {
						if len(valbts2) == 1 && valbts2[0] == 1 {
							valdbopt := orderdata.FixKeyLenOption(4)
							valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), valdbopt)
						} else {
							op := orderthumb.ID4BytesOption()
							memdb, _ = orderthumb.OpenOrderData(valbts2, oidb.opt.CompressType, op)
						}
					} else {
						if len(valbts2) == 1 && valbts2[0] == 1 {
							valdbopt := orderdata.FixKeyLenOption(8)

							valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), valdbopt)
						} else {
							op := orderthumb.ID8BytesOption()
							memdb, _ = orderthumb.OpenOrderData(valbts2, oidb.opt.CompressType, op)
						}
					}
					if valdb == nil && memdb == nil {
						//log.Println("erro valdb == nil && memdb == nil", valtypeid, len(valbts2), valbts2, valbts, toolfunc.StdFileNameNoSimplify(name), name, oidb.opt.CompressType, len(valbts), valbts)
						//panic("error")
						//if useValAsNameIndex == false {
						//	namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
						//} else {
						//	namels = namels[:len(namels)-1]
						//}
						//continue
					}
					if memdb != nil {
						memdb.Remove(valbts)
						tobuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
						var tobs []byte
						if oidb.opt.CompressType == CompressType_Flate {
							tobs = memdb.ToFlateBytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Lz4 {
							tobs = memdb.ToLz4Bytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Snappy {
							tobs = memdb.ToSnappyBytes(tobuf)
						} else if oidb.opt.CompressType == CompressType_Zip {
							tobs = memdb.ToZipBytes(tobuf)
						}
						oidb.namevalues.RemovePush(gvrkey, tobs, true)
						bytespool.Put(tobuf)
						memdb.Close()
					} else if valdb != nil {
						valdb.Remove(valbts)
						valdb.Close()
					}
					oidb.valsMu.Unlock()
					if useValAsNameIndex == false {
						namels = append(namels, Bytes2HumanVal(valbts, int(valtypeid)))
					} else {
						namels = namels[:len(namels)-1]
					}
					bytespool.Put(gvbuf)
					bytespool.Put(gvrkey)
				}

			}
		default:
			//return false
		}
	}
	oidb.tempnamevalmu.Unlock()
	oidb.DeleteList(id, namels)
	bytespool.Put(tempbs)
	bytespool.Put(idbs)
	stringspool.Put(namels)
	return true
}

func (oidb *OrderIndex) DeleteNameValue(id uint64, name string, value interface{}, useValAsNameIndex bool) bool {
	if name == "" {
		return false
	}
	tempbs := bytespool.Get(8) //tempbs use for val must 8 byte
	valbts, valtypeid := value2Bytes(tempbs, value)

	key := name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(valbts, int(valtypeid))
	gvrkey := bytespool.Gen(len(key)+1, 0)
	gvrkey = append(gvrkey, []byte(key)...)
	gvrkey = append(gvrkey, 0)

	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	indexname_cnt := make(map[string]int, 0)
	gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
	oidb.tempnameidsmu.Lock()
	if oidb.opt.SaveNameIdsToFile == 1 {
		oidb.idsMu.Lock()
		fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
		rlctt := toolfunc.StringReplaceByLength(fkeyctt, string(idbs), "", len(idbs), 1)
		ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), rlctt, 0666)
		oidb.idsMu.Unlock()
		indexname_cnt[key] = len(rlctt) / len(idbs)
		bytespool.Put(rlctt)
	} else {
		ids, bids := oidb.tempnameids[key]
		if bids {
			for i := len(ids.val) - oidb.opt.UseIDByteCnt; i >= 0; i -= oidb.opt.UseIDByteCnt {
				if bytes.Compare(ids.val[i:i+oidb.opt.UseIDByteCnt], idbs) == 0 {
					ids.val = append(ids.val[:i], ids.val[i+oidb.opt.UseIDByteCnt:]...)
					//log.Println("orderdbbuf.go 698", ids, i)
				}
			}
			if len(ids.val) > 0 {
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			} else {
				bytespool.Put(ids.val)
				tempnameidsvalpool.Put(ids)
				delete(oidb.tempnameids, key)
			}
		}
		oidb.idsMu.Lock()
		idsvalbts, _ := oidb.nameids.GetVal(gvrkey, gvbuf)
		var memdb *orderthumb.OrderData
		var iddb *orderdata.OrderData
		if len(idsvalbts) == 1 && idsvalbts[0] == 1 { //not memdb
			if oidb.opt.SaveNameIdsToFile == 2 {
				fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
				rmkpos := BytesQuickFindEqualAsc(fkeyctt, oidb.opt.UseIDByteCnt, idbs, 0, len(fkeyctt)/oidb.opt.UseIDByteCnt-1)
				if rmkpos != -1 {
					fkeyctt = append(fkeyctt[:rmkpos], fkeyctt[rmkpos+oidb.opt.UseIDByteCnt:]...)
					ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, 0666)
				}
				indexname_cnt[key] = len(fkeyctt) / len(idbs)
			} else {
				iddbopt := orderdata.FixKeyLenOption(8)
				var iddbe error
				iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
				if iddbe != nil {
					panic(toolfunc.FileStackError(16) + ":" + iddbe.Error())
				}
			}
		} else {
			if oidb.opt.UseSerialIds == 1 {
				rmkpos := BytesQuickFindEqualAsc(idsvalbts, oidb.opt.UseIDByteCnt, idbs, 0, len(idsvalbts)/oidb.opt.UseIDByteCnt-1)
				idsvalbts = append(idsvalbts[:rmkpos], idsvalbts[rmkpos+oidb.opt.UseIDByteCnt:]...)
				oidb.nameids.RemovePush(gvrkey, idsvalbts, true)
			} else {
				op := orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt)
				memdb, _ = orderthumb.OpenOrderData(idsvalbts, oidb.opt.CompressType, op)
			}
		}
		if memdb != nil {
			memdb.Remove(idbs)
			tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			var tobs []byte
			if oidb.opt.CompressType == CompressType_Flate {
				tobs = memdb.ToFlateBytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Lz4 {
				tobs = memdb.ToLz4Bytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Snappy {
				tobs = memdb.ToSnappyBytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Zip {
				tobs = memdb.ToZipBytes(tobuf)
			}
			oidb.nameids.RemovePush(gvrkey, tobs, true)
			indexname_cnt[key] = int(memdb.Count())
			memdb.Close()
			bytespool.Put(tobuf)
		} else if iddb != nil {
			iddb.Remove(idbs)
			indexname_cnt[key] = int(memdb.Count())
			iddb.Close()
		}
		oidb.idsMu.Unlock()
	}
	bytespool.Put(gvbuf)
	bytespool.Put(gvrkey)
	oidb.tempnameidsmu.Unlock()

	oidb.tempnamevalmu.Lock()
	vals, bvals := oidb.tempnameval[name]
	if bvals {
		for i := len(vals.val) - len(valbts); i >= 0; i -= len(valbts) {
			if bytes.Compare(vals.val[i:i+len(valbts)], valbts) == 0 {
				vals.val = append(vals.val[:i], vals.val[i+len(valbts):]...)
			}
		}
		if len(vals.val) > 1 {
			vals.lastmodsec = time.Now().Unix()
			oidb.tempnameval[name] = vals
		} else {
			bytespool.Put(vals.val)
			tempnamevalvalpool.Put(vals)
			delete(oidb.tempnameval, name)
		}
	}

	if indexname_cnt[name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(valbts, int(valtypeid))] == 0 {
		rkey := bytespool.Gen(len(name)+1, 0)
		rkey = append(rkey, []byte(name)...)
		rkey = append(rkey, 0)
		gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
		oidb.valsMu.Lock()
		valbts2, _ := oidb.namevalues.GetVal(rkey, gvbuf)
		var valdb *orderdata.OrderData
		var memdb *orderthumb.OrderData
		if valtypeid <= 2 {
			if len(valbts2) == 1 && valbts2[0] == 1 {
				valdbopt := orderdata.FixKeyLenOption(4)
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), valdbopt)
			} else {
				op := orderthumb.ID4BytesOption()
				memdb, _ = orderthumb.OpenOrderData(valbts2, oidb.opt.CompressType, op)
			}
		} else {
			if len(valbts2) == 1 && valbts2[0] == 1 {
				valdbopt := orderdata.FixKeyLenOption(8)
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), valdbopt)
			} else {
				op := orderthumb.ID8BytesOption()
				memdb, _ = orderthumb.OpenOrderData(valbts2, oidb.opt.CompressType, op)
			}
		}
		if valdb == nil && memdb == nil {
			//log.Println(valtypeid, len(valbts), valbts2, valbts, toolfunc.StdFileNameNoSimplify(name), name, oidb.opt.CompressType, len(valbts), valbts)
			//panic("error")
		}
		if memdb != nil {
			memdb.Remove(valbts)
			tobuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
			var tobs []byte
			if oidb.opt.CompressType == CompressType_Flate {
				tobs = memdb.ToFlateBytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Lz4 {
				tobs = memdb.ToLz4Bytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Snappy {
				tobs = memdb.ToSnappyBytes(tobuf)
			} else if oidb.opt.CompressType == CompressType_Zip {
				tobs = memdb.ToZipBytes(tobuf)
			}
			oidb.namevalues.RemovePush(rkey, tobs, true)
			bytespool.Put(tobuf)
			memdb.Close()
		} else if valdb != nil {
			valdb.Remove(valbts)
			valdb.Close()
		}
		bytespool.Put(rkey)
		bytespool.Put(gvbuf)
	}
	oidb.valsMu.Unlock()
	oidb.tempnamevalmu.Unlock()
	sentwords := stringspool.Gen(3, 0)
	if useValAsNameIndex {
		sentwords = append(sentwords, name)
		sentwords = append(sentwords, Bytes2HumanVal(valbts, int(valtypeid)))
		oidb.DeleteList(id, sentwords)
	}
	stringspool.Put(sentwords)
	bytespool.Put(tempbs)
	bytespool.Put(idbs)
	return true
}

func (oidb *OrderIndex) Delete(id uint64, wordset map[string]int) bool {
	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	oidb.tempnameidsmu.Lock()
	for key, _ := range wordset {
		_, bldkey := oidb.ignoreWordsM[key]
		if bldkey {
			continue
		}
		if key == "" {
			continue
		}
		ids, bids := oidb.tempnameids[key]
		if bids {
			for i := len(ids.val) - oidb.opt.UseIDByteCnt; i >= 0; i -= oidb.opt.UseIDByteCnt {
				if bytes.Compare(ids.val[i:i+oidb.opt.UseIDByteCnt], idbs) == 0 {
					ids.val = append(ids.val[:i], ids.val[i+oidb.opt.UseIDByteCnt:]...)
				}
			}
			if len(ids.val) > 0 {
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			} else {
				bytespool.Put(ids.val)
				tempnameidsvalpool.Put(ids)
				delete(oidb.tempnameids, key)
			}
		}
		if oidb.opt.SaveNameIdsToFile == 1 {
			oidb.idsMu.Lock()
			fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
			rlctt := toolfunc.StringReplaceByLength(fkeyctt, string(idbs), "", len(idbs), 1)
			ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), rlctt, 0666)
			bytespool.Put(rlctt)
			oidb.idsMu.Unlock()
		} else {
			gvrkey := bytespool.Gen(len(key)+1, 0)
			gvrkey = append(gvrkey, []byte(key)...)
			gvrkey = append(gvrkey, 0)
			gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			oidb.idsMu.Lock()
			valbts, _ := oidb.nameids.GetVal(gvrkey, gvbuf)
			var memdb *orderthumb.OrderData
			var iddb *orderdata.OrderData
			if len(valbts) == 1 && valbts[0] == 1 { //not memdb
				if oidb.opt.SaveNameIdsToFile == 2 {
					fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
					rmkpos := BytesQuickFindEqualAsc(fkeyctt, oidb.opt.UseIDByteCnt, idbs, 0, len(fkeyctt)/oidb.opt.UseIDByteCnt-1)
					if rmkpos != -1 {
						fkeyctt = append(fkeyctt[:rmkpos], fkeyctt[rmkpos+oidb.opt.UseIDByteCnt:]...)
						ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, 0666)
					}
					oidb.idsMu.Unlock()
					bytespool.Put(gvbuf)
					bytespool.Put(gvrkey)
					continue
				} else {
					iddbopt := orderdata.FixKeyLenOption(8)
					var iddbe error
					iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
					if iddbe != nil {
						panic(toolfunc.FileStackError(16) + ":" + iddbe.Error())
					}
				}
			} else {
				if oidb.opt.UseSerialIds == 1 {
					rmkpos := BytesQuickFindEqualAsc(valbts, oidb.opt.UseIDByteCnt, idbs, 0, len(valbts)/oidb.opt.UseIDByteCnt-1)
					valbts = append(valbts[:rmkpos], valbts[rmkpos+oidb.opt.UseIDByteCnt:]...)
					oidb.nameids.RemovePush(gvrkey, valbts, true)
				} else {
					op := orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt)
					memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
				}
			}
			if iddb == nil && memdb == nil {
				//log.Println(len(valbts), valbts, key, toolfunc.StdFileNameNoSimplify(key), oidb.opt.CompressType, len(valbts), valbts)
				//panic("error")
				//continue
			}
			if memdb != nil {
				memdb.Remove(idbs)
				tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
				var tobs []byte
				if oidb.opt.CompressType == CompressType_Flate {
					tobs = memdb.ToFlateBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Lz4 {
					tobs = memdb.ToLz4Bytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Snappy {
					tobs = memdb.ToSnappyBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Zip {
					tobs = memdb.ToZipBytes(tobuf)
				}
				oidb.nameids.RemovePush(gvrkey, tobs, true)
				memdb.Close()
				bytespool.Put(tobuf)
			} else if iddb != nil {
				iddb.Remove(idbs)
				iddb.Close()
			}
			oidb.idsMu.Unlock()
			bytespool.Put(gvbuf)
			bytespool.Put(gvrkey)
		}
	}
	oidb.tempnameidsmu.Unlock()
	bytespool.Put(idbs)
	return true
}

func (oidb *OrderIndex) DeleteList(id uint64, wordlist []string) bool {
	idbs := bytespool.Get(oidb.opt.UseIDByteCnt)
	toolfunc.BytesPutUint64(idbs, oidb.opt.UseIDByteCnt, id)
	oidb.tempnameidsmu.Lock()
	for _, key := range wordlist {
		_, bldkey := oidb.ignoreWordsM[key]
		if bldkey {
			continue
		}
		if key == "" {
			continue
		}
		ids, bids := oidb.tempnameids[key]
		if bids {
			for i := len(ids.val) - oidb.opt.UseIDByteCnt; i >= 0; i -= oidb.opt.UseIDByteCnt {
				if bytes.Compare(ids.val[i:i+oidb.opt.UseIDByteCnt], idbs) == 0 {
					ids.val = append(ids.val[:i], ids.val[i+oidb.opt.UseIDByteCnt:]...)
				}
			}
			if len(ids.val) > 0 {
				ids.lastmodsec = time.Now().Unix()
				oidb.tempnameids[key] = ids
			} else {
				bytespool.Put(ids.val)
				tempnameidsvalpool.Put(ids)
				delete(oidb.tempnameids, key)
			}
		}
		if oidb.opt.SaveNameIdsToFile == 1 {
			oidb.idsMu.Lock()
			fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
			rlctt := toolfunc.StringReplaceByLength(fkeyctt, string(idbs), "", len(idbs), 1)
			ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), rlctt, 0666)
			oidb.idsMu.Unlock()
			bytespool.Put(rlctt)
		} else {
			gvrkey := bytespool.Gen(len(key)+1, 0)
			gvrkey = append(gvrkey, []byte(key)...)
			gvrkey = append(gvrkey, 0)
			gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			oidb.idsMu.Lock()
			valbts, _ := oidb.nameids.GetVal(gvrkey, gvbuf)
			var memdb *orderthumb.OrderData
			var iddb *orderdata.OrderData
			if len(valbts) == 1 && valbts[0] == 1 { //not memdb
				if oidb.opt.SaveNameIdsToFile == 2 {
					fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
					rmkpos := BytesQuickFindEqualAsc(fkeyctt, oidb.opt.UseIDByteCnt, idbs, 0, len(fkeyctt)/oidb.opt.UseIDByteCnt-1)
					if rmkpos != -1 {
						fkeyctt = append(fkeyctt[:rmkpos], fkeyctt[rmkpos+oidb.opt.UseIDByteCnt:]...)
						ioutil.WriteFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, 0666)
					}
					oidb.idsMu.Unlock()
					bytespool.Put(gvbuf)
					bytespool.Put(gvrkey)
					continue
				} else {
					iddbopt := orderdata.FixKeyLenOption(8)
					var iddbe error
					iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
					if iddbe != nil {
						panic(toolfunc.FileStackError(16) + ":" + iddbe.Error())
					}
				}
			} else {
				if oidb.opt.UseSerialIds == 1 {
					rmkpos := BytesQuickFindEqualAsc(valbts, oidb.opt.UseIDByteCnt, idbs, 0, len(valbts)/oidb.opt.UseIDByteCnt-1)
					valbts = append(valbts[:rmkpos], valbts[rmkpos+oidb.opt.UseIDByteCnt:]...)
					oidb.nameids.RemovePush(gvrkey, valbts, true)
				} else {
					op := orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt)
					memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, op)
				}
			}
			if iddb == nil && memdb == nil {
				//log.Println(len(valbts), valbts, key, toolfunc.StdFileNameNoSimplify(key), oidb.opt.CompressType, len(valbts), valbts)
				//panic("error")
				//continue
			}
			if memdb != nil {
				memdb.Remove(idbs)
				tobuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
				var tobs []byte
				if oidb.opt.CompressType == CompressType_Flate {
					tobs = memdb.ToFlateBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Lz4 {
					tobs = memdb.ToLz4Bytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Snappy {
					tobs = memdb.ToSnappyBytes(tobuf)
				} else if oidb.opt.CompressType == CompressType_Zip {
					tobs = memdb.ToZipBytes(tobuf)
				}
				oidb.nameids.RemovePush(gvrkey, tobs, true)
				memdb.Close()
				bytespool.Put(tobuf)
			} else if iddb != nil {
				iddb.Remove(idbs)
				iddb.Close()
			}
			oidb.idsMu.Unlock()
			bytespool.Put(gvbuf)
			bytespool.Put(gvrkey)
		}
	}
	oidb.tempnameidsmu.Unlock()
	bytespool.Put(idbs)
	return true
}

func printFkeyids(path string, segbytecnt int) {
	ctt, _ := ioutil.ReadFile(path)
	fmt.Printf("%s ", path)
	for i := 0; i < len(ctt); i += segbytecnt {
		fmt.Printf("%d ", toolfunc.BytesUint64(ctt[i:i+segbytecnt], segbytecnt))
	}
	fmt.Printf("\n")
}

func printBytesIds(key string, ctt []byte, segbytecnt int) {
	fmt.Printf("%s ", key)
	for i := 0; i < len(ctt); i += segbytecnt {
		fmt.Printf("%d ", toolfunc.BytesUint64(ctt[i:i+segbytecnt], segbytecnt))
	}
	fmt.Printf("\n")
}

func (oidb *OrderIndex) idsIndexLoad(key string) (memdb *orderthumb.OrderData, fdb *orderdata.OrderData, idsf *IdsFile) {
	if oidb.opt.SaveNameIdsToFile == 1 {
		fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
		//log.Println("keyfkeyids", key, oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key))
		//printFkeyids(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), oidb.opt.UseIDByteCnt)
		return nil, nil, NewIdsFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, oidb.opt.UseIDByteCnt)
	} else {
		keyw0 := bytespool.Gen(len(key)+1, 0)
		keyw0 = append(keyw0, []byte(key)...)
		keyw0 = append(keyw0, 0)
		valbts, _ := oidb.nameids.GetVal(keyw0, nil)
		if len(valbts) == 1 && valbts[0] == 1 {
			if oidb.opt.SaveNameIdsToFile == 2 {
				fkeyctt, _ := ioutil.ReadFile(oidb.oidbpath + "/fkeyids/" + toolfunc.StdFileNameNoSimplify(key))
				bytespool.Put(keyw0)
				//log.Println("keyfkeyids1:", key, oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key))
				//printFkeyids(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), oidb.opt.UseIDByteCnt)
				return nil, nil, NewIdsFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), fkeyctt, oidb.opt.UseIDByteCnt)
			} else {
				valdbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
				iddb, iddbe := orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), valdbopt)
				if iddbe != nil {
					panic(toolfunc.FileStackError(16) + ":error path:" + oidb.oidbpath + "/nameids/" + toolfunc.StdFileNameNoSimplify(key))
				}
				bytespool.Put(keyw0)
				//log.Println("keyfkeyids2:", key, oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key))
				return nil, iddb, nil
			}
		} else {
			if oidb.opt.UseSerialIds == 1 {
				bytespool.Put(keyw0)
				//log.Println("loadidkey", key, "valbts", valbts)
				//printBytesIds(key, valbts, oidb.opt.UseIDByteCnt)
				return nil, nil, NewIdsFile("[serialids]", valbts, oidb.opt.UseIDByteCnt)
			} else {
				memids, _ := orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt))
				bytespool.Put(keyw0)
				//log.Println("keyfkeyids3:", key, len(valbts), valbts)
				return memids, nil, nil
			}
		}
	}
}
func (oidb *OrderIndex) idsIndexUnload(key string, memdb *orderthumb.OrderData, fdb *orderdata.OrderData, nidsf *IdsFile) {
	if nidsf != nil {
		nidsf.Close()
	}
	if memdb != nil {
		//bytespool.Put(memdb.M)
		memdb.Close()
	}
	if fdb != nil {
		fdb.Close()
		// path := fdb.GetPath()
		// subpa := string(regexp.MustCompile("/[^/]+/[^/]+$").Find([]byte(path)))
		// olddbref, bold := oidb.path_orderfdb[subpa]
		// if bold {
		// 	if olddbref.count-1 == 0 {
		// 		delete(oidb.path_orderfdb, subpa)
		// 		fdb.Close()
		// 	} else {
		// 		olddbref.count -= 1
		// 	}
		// } else {
		// 	panic("unkow error")
		// }
	}
}

func HumanVal2Bytes(humanval string, valtypeid int, hvretinbuf []byte) (buf []byte) {
	if hvretinbuf != nil {
		buf = hvretinbuf
	} else {
		//buf = make([]byte, 8)
		panic("error")
	}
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

func (oidb *OrderIndex) valsIndexLoad(name, cond, value string, curvalue []byte, bneednamedb bool) (retval []byte, valcount int, nameidsm *orderthumb.OrderData, nameidsf *orderdata.OrderData, namidf *IdsFile, validsm *orderthumb.OrderData, validsf *orderdata.OrderData, valtype []byte) {
	bneednamedb = false
	//p("valload", name, cond, value, curvalue, bneednamedb, curvalue == nil)
	rname := bytespool.Gen(len(name)+1, 0)
	rname = append(rname, []byte(name)...)
	rname = append(rname, 0)
	defer bytespool.Put(rname)
	if cond == ">" || cond == ">=" || cond == "==" {
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(4)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(8)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		if curvalue == nil {
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			valbts := HumanVal2Bytes(value, int(valtype[0]), hvretinbuf)
			var nextkey []byte
			var bn error = errors.New("error")
			valcount := 0
			if valmem != nil {
				if cond == ">=" || cond == "==" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil && cond != "==" {
					nextkey, bn = valmem.NextKey(valbts, nil, true)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				if cond != "==" {
					ck := bytespool.Get(8)
					ck = ck[:len(nextkey)]
					copy(ck, nextkey)
					nbuf2 := bytespool.Get(8)
					for true {
						tn, btn := valmem.NextKey(ck, nbuf2, true)
						if btn != nil {
							break
						}
						valcount += 1
						ck = ck[:len(tn)]
						copy(ck, tn)
					}
					bytespool.Put(nbuf2)
					bytespool.Put(ck)
				}
				//valmem.Close()
			} else {
				if cond == ">=" || cond == "==" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil && cond != "==" {
					nextkey, bn = valordb.NextKey(valbts, nil, true)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				if cond != "==" {
					ck := bytespool.Get(8)
					ck = ck[:len(nextkey)]
					copy(ck, nextkey)
					nbuf2 := bytespool.Get(8)
					defer bytespool.Put(nbuf2)
					defer bytespool.Put(ck)
					defer func() {
						if r := recover(); r != nil {
							log.Println("error:", r, "ck", ck, "nbuf2", nbuf2)
							panic(toolfunc.FileStackError(16))
						}
					}()
					var fortestbool bool
					if rand.Int()%2 == 0 {
						fortestbool = true
					}
					log.Println("fortestbool", fortestbool)
					for true {
						tn, btn := valordb.NextKey(ck, nbuf2, fortestbool)
						if btn != nil {
							break
						}
						valcount += 1
						ck = ck[:len(tn)]
						copy(ck, tn)
					}
				}
				//valordb.Close()
			}
			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			//log.Println(">= valIndexLoad", name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(nextkey, int(valtype[0])), valdb.Count())
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.NextKey(curvalue, nil, true)
			} else {
				nextkey, bn = valordb.NextKey(curvalue, nil, true)
			}
			if bn != nil {
				return nil, 0, nil, nil, nil, nil, nil, nil
			}
			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			//log.Println(">= valIndexLoad", name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(nextkey, int(valtype[0])), valdb.Count())
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		}
	} else if cond == "<" || cond == "<=" {
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(4)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(8)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		if curvalue == nil {
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			valbts := HumanVal2Bytes(value, int(valtype[0]), hvretinbuf)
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
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				prebuf := bytespool.Get(8)
				for true {
					tn, btn := valmem.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				bytespool.Put(prebuf)
				bytespool.Put(ck)
				//valmem.Close()
			} else {
				if cond == "<=" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(ck)]
				copy(ck, nextkey)
				prebuf := bytespool.Get(8)
				for true {
					tn, btn := valordb.PreviousKey(ck, prebuf)
					if btn != nil {
						break
					}
					valcount += 1
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				bytespool.Put(prebuf)
				bytespool.Put(ck)
				//valordb.Close()
			}

			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			//log.Println("<= valIndexLoad", name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(nextkey, int(valtype[0])), valdb.Count())
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.PreviousKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.PreviousKey(curvalue, nil)
				//valordb.Close()
			}
			if bn != nil {
				return nil, 0, nil, nil, nil, nil, nil, nil
			}
			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			//log.Println("<= valIndexLoad", name+oidb.opt.AttriAndValSepStr+Bytes2HumanVal(nextkey, int(valtype[0])), valdb.Count())
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		}
	} else if cond == "<<" {
		valuels := strings.Split(value, ",")
		valtype, bvt := oidb.namevaltype.GetVal(rname, nil)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(4)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(8)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		if curvalue == nil {
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			valbts := HumanVal2Bytes(valuels[0], int(valtype[0]), hvretinbuf)
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				if cond == "<<" {
					nextkey, bn = valmem.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valmem.NextKey(valbts, nil, true)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				hvretinbuf := bytespool.Get(8)
				defer bytespool.Put(hvretinbuf)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)
				prebuf := bytespool.Get(oidb.opt.UseIDByteCnt)
				for true {
					tn, btn := valmem.NextKey(ck, prebuf, true)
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
				bytespool.Put(prebuf)
				bytespool.Put(ck)
				//valmem.Close()
			} else {
				if cond == "<<" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.NextKey(valbts, nil, true)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				hvretinbuf := bytespool.Get(8)
				defer bytespool.Put(hvretinbuf)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)
				prebuf := bytespool.Get(8)
				for true {
					tn, btn := valordb.NextKey(ck, prebuf, true)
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
				bytespool.Put(prebuf)
				bytespool.Put(ck)
				//valordb.Close()
			}
			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.NextKey(curvalue, nil, true)
				valmem.Close()
			} else {
				nextkey, bn = valordb.NextKey(curvalue, nil, true)
				//valordb.Close()
			}
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			if bn != nil || bytes.Compare(nextkey, HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)) > 0 {
				return nil, 0, nil, nil, nil, nil, nil, nil
			}
			valdb, valfdb, nameidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, nameidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		}
	} else if cond == ">>" {
		valuels := strings.Split(value, ",")
		vtbuf := bytespool.Get(8)
		defer bytespool.Put(vtbuf)
		valtype, bvt := oidb.namevaltype.GetVal(rname, vtbuf)
		if bvt != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		valsbytes, bvalbs := oidb.namevalues.GetVal(rname, nil)
		if bvalbs != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		var valordb *orderdata.OrderData
		var valmem *orderthumb.OrderData
		var valmeme error = errors.New("error")
		if valtype[0] <= 2 {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(4)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valsbytes) == 1 && valsbytes[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(8)

				valordb, valmeme = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(name), iddbopt)
			} else {
				valmem, valmeme = orderthumb.OpenOrderData(valsbytes, oidb.opt.CompressType, orderthumb.ID8BytesOption())
			}
		}
		if valmeme != nil {
			return nil, 0, nil, nil, nil, nil, nil, nil
		}
		if curvalue == nil {
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			valbts := HumanVal2Bytes(valuels[0], int(valtype[0]), hvretinbuf)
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
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				ck = ck[:len(ck)]
				copy(ck, nextkey)
				hvretinbuf := bytespool.Get(8)
				defer bytespool.Put(hvretinbuf)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)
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
				//valmem.Close()
			} else {
				if cond == ">>" {
					nextkey, bn = valordb.Fill(valbts, nil)
				}
				if bn != nil {
					nextkey, bn = valordb.PreviousKey(valbts, nil)
				}
				if bn != nil {
					return nil, 0, nil, nil, nil, nil, nil, nil
				}
				valcount += 1
				ck := bytespool.Get(8)
				defer bytespool.Put(ck)
				ck = ck[:len(nextkey)]
				copy(ck, nextkey)
				hvretinbuf := bytespool.Get(8)
				defer bytespool.Put(hvretinbuf)
				finishbs := HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)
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
					ck = ck[:len(tn)]
					copy(ck, tn)
				}
				//valordb.Close()
			}
			valdb, valfdb, namidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, namidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		} else {
			var nextkey []byte
			var bn error = errors.New("error")
			if valmem != nil {
				nextkey, bn = valmem.PreviousKey(curvalue, nil)
				valmem.Close()
			} else {
				nextkey, bn = valordb.PreviousKey(curvalue, nil)
				//valordb.Close()
			}
			hvretinbuf := bytespool.Get(8)
			defer bytespool.Put(hvretinbuf)
			if bn != nil || bytes.Compare(nextkey, HumanVal2Bytes(valuels[1], int(valtype[0]), hvretinbuf)) < 0 {
				return nil, 0, nil, nil, nil, nil, nil, nil
			}
			valdb, valfdb, nameidf := oidb.idsIndexLoad(name + oidb.opt.AttriAndValSepStr + Bytes2HumanVal(nextkey, int(valtype[0])))
			if bneednamedb == true {
				//先后顺序是:名字*值-IDs数据库;名字全部值数据库;
				return nextkey, valcount, valdb, valfdb, nameidf, valmem, valordb, valtype
			} else {
				//只返回 名字*值-IDs数据库
				if valmem != nil {
					valmem.Close()
				}
				if valordb != nil {
					valordb.Close()
				}
				return nextkey, valcount, valdb, valfdb, namidf, nil, nil, valtype
			}
		}
	}
	return nil, 0, nil, nil, nil, nil, nil, nil
}

/*
可以看着单句查找ID,无Attribute ID
1:name1 name2 name3 name4
2:name1>3 name2<9 name3==999 name4 name5 name6 name7>=82883 name8<=327437  -name9 -name10 3<name11<10 10>name12>3
one sentence find
return iterator after used must close
*/
func (oidb *OrderIndex) Find(names []string, newtoold bool, losecnt int) *Iterator {
	ido := NewIterator(newtoold, oidb, names, true)
	if ido == nil {
		return nil
	}
	if losecnt < 0 || losecnt >= len(names) {
		losecnt = 0
	}
	ido.SetAllowLoseCount(losecnt)
	return ido
}

func (oidb *OrderIndex) FindLine(names []string, newtoold bool, losecnt, sentenceIdBitSize, sentenceIndex int) *Iterator {
	ido := NewIterator(newtoold, oidb, names, true)
	ido.setSentenceIndex(sentenceIdBitSize, sentenceIndex)
	if ido == nil {
		return nil
	}
	if losecnt < 0 || losecnt >= len(names) {
		losecnt = 0
	}
	ido.SetAllowLoseCount(losecnt)
	return ido
}

type GroupInfo struct {
	Tag          string
	Names        []string
	AllowLoseCnt int
	StepType     int //name is and relation. or name is or relation;and equal 1;minus equal 3;or equal 2;number compare equal 4;
	Groups       []*GroupInfo
	namebaseit   *Iterator
	names_or_it  *OrIterator
	newtoold     bool
	odb          *OrderIndex
	seekfromid   uint64
}

func (grp *GroupInfo) Close() error {
	if grp.namebaseit != nil {
		grp.namebaseit.Close()
	}
	if grp.names_or_it != nil {
		grp.names_or_it.Close()
	}
	return nil
}

func (grp *GroupInfo) SetSeekFrom(id uint64) bool {
	if len(grp.Groups) == 0 {
		switch grp.StepType {
		case 1:
			if grp.namebaseit == nil {
				grp.namebaseit = NewIterator(grp.newtoold, grp.odb, grp.Names, false)
			}
			grp.namebaseit.SetSeekFrom(id)
			return true
		case 2:
			if grp.names_or_it == nil {
				grp.names_or_it = NewOrIterator(grp.newtoold, grp.odb, grp.Names, false)
			}
			grp.names_or_it.SetSeekFrom(id)
			return true
		case 3: //无意义
			if grp.names_or_it == nil {
				grp.names_or_it = NewOrIterator(grp.newtoold, grp.odb, grp.Names, false)
			}
			return true
		case 4: //无意义
			if grp.namebaseit == nil {
				grp.namebaseit = NewIterator(grp.newtoold, grp.odb, grp.Names, false)
			}
			return true
		default:
			panic(toolfunc.FileStackError(16) + ":use error")
		}
	} else {
		for _, group := range grp.Groups {
			srl := group.SetSeekFrom(id)
			if srl == false {
				return false
			}
		}
		return true
	}
	return false
}

func (grp *GroupInfo) GetId() uint64 {
	return grp.seekfromid
}

func (grp *GroupInfo) Next() bool {
	if len(grp.Groups) == 0 {
		if len(grp.Names) > 0 {
			switch grp.StepType {
			case 1: //and
				if grp.namebaseit == nil {
					grp.namebaseit = NewIterator(grp.newtoold, grp.odb, grp.Names, false)
				}
				if grp.newtoold == false {
					foundid := grp.namebaseit.nextId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				} else {
					foundid := grp.namebaseit.previousId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				}
			case 2: //or
				if grp.names_or_it == nil {
					grp.names_or_it = NewOrIterator(grp.newtoold, grp.odb, grp.Names, false)
				}
				if grp.newtoold == false {
					foundid := grp.names_or_it.nextId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				} else {
					foundid := grp.names_or_it.previousId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				}
			case 3: //minus
				if grp.names_or_it == nil {
					grp.names_or_it = NewOrIterator(grp.newtoold, grp.odb, grp.Names, false)
				}
				if grp.newtoold == false {
					foundid := grp.names_or_it.nextId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				} else {
					foundid := grp.names_or_it.previousId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				}
			case 4:
				if grp.namebaseit == nil {
					grp.namebaseit = NewIterator(grp.newtoold, grp.odb, grp.Names, false)
				}
				if grp.newtoold == false {
					foundid := grp.namebaseit.nextId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				} else {
					foundid := grp.namebaseit.previousId(grp.seekfromid)
					if foundid == 0 || grp.seekfromid == foundid {
						return false
					}
					grp.seekfromid = foundid
					return true
				}
			default:
				return false
			}
		} else {
			return false
		}
	} else {
		if grp.newtoold {
		tryagain1:
			idcntmap := make(map[uint64]int, 0)
			losecnt := 0
			for _, gp := range grp.Groups {
				gp.SetSeekFrom(grp.seekfromid)
			}
			minusgpcnt := 0
			for _, gp := range grp.Groups {
				if gp.StepType == 1 || gp.StepType == 2 || gp.StepType == 4 {
					if gp.Next() {
						id := gp.GetId()
						idcntmap[id] += 1
					} else {
						losecnt += 1
					}
				} else if gp.StepType == 3 {
					minusgpcnt += 1
				} else {
					panic(toolfunc.FileStackError(16) + ":error")
				}
			}
			_, maxkey, maxcntkey, maxcnt, _, _ := nonezeromaxcnt(idcntmap)
			if losecnt == grp.AllowLoseCnt || grp.StepType == 2 {
				switch grp.StepType {
				case 1:
					if maxcnt == len(grp.Groups)-minusgpcnt-grp.AllowLoseCnt {
						for _, gp := range grp.Groups {
							if gp.StepType == 3 {
								gp.seekfromid = maxcntkey + 1
								if gp.Next() {
									id := gp.GetId()
									if id == maxcntkey {
										grp.seekfromid = maxcntkey
										goto tryagain1
									}
								}
							}
						}
						grp.seekfromid = maxcntkey
						return true
					} else {
						//去掉losecnt个最小的，用倒数第3个加1尝试
						losemaxkey := LoseCntMaxkeyForPrevious(idcntmap, grp.AllowLoseCnt)
						if losemaxkey != 0 {
							grp.seekfromid = losemaxkey
							goto tryagain1
						} else {
							return false
						}
					}
				case 2:
					for _, gp := range grp.Groups {
						if gp.StepType == 3 {
							gp.seekfromid = maxkey + 1
							if gp.Next() {
								id := gp.GetId()
								if id == maxkey {
									grp.seekfromid = maxkey
									goto tryagain1
								}
							}
						}
					}
					grp.seekfromid = maxkey
					return true
				case 3:
					panic(toolfunc.FileStackError(16) + ":should not have minus with group")
				case 4:
					panic(toolfunc.FileStackError(16) + ":should not have number compare with group")
				default:
					return false
				}
			} else if losecnt <= grp.AllowLoseCnt {
				switch grp.StepType {
				case 1:
					losemaxkey := LoseCntMaxkeyForPrevious(idcntmap, grp.AllowLoseCnt)
					if losemaxkey != 0 {
						grp.seekfromid = losemaxkey
						goto tryagain1
					} else {
						return false
					}
				case 2:
					if maxkey != 0 {
						grp.seekfromid = maxkey
						return true
					}
					return false
				default:
					return false
				}
			} else {
				return false
			}
		} else {
		tryagain2:
			idcntmap := make(map[uint64]int, 0)
			losecnt := 0
			for _, gp := range grp.Groups {
				gp.SetSeekFrom(grp.seekfromid)
			}
			minusgpcnt := 0
			for _, gp := range grp.Groups {
				if gp.StepType == 1 || gp.StepType == 2 || gp.StepType == 4 {
					if gp.Next() {
						id := gp.GetId()
						idcntmap[id] += 1
					} else {
						losecnt += 1
					}
				} else if gp.StepType == 3 {
					minusgpcnt += 1
				} else {
					panic(toolfunc.FileStackError(16) + ":error")
				}
			}
			minkey, maxkey, maxcntkey, maxcnt, _, _ := nonezeromaxcnt(idcntmap)
			if losecnt == grp.AllowLoseCnt {
				switch grp.StepType {
				case 1:
					if maxcnt == len(grp.Groups)-minusgpcnt-grp.AllowLoseCnt {
						for _, gp := range grp.Groups {
							if gp.StepType == 3 {
								gp.seekfromid = maxcntkey - 1
								if gp.Next() {
									id := gp.GetId()
									if id == maxcntkey {
										grp.seekfromid = maxcntkey
										goto tryagain2
									}
								}
							}
						}
						grp.seekfromid = maxcntkey
						return true
					} else {
						//去掉losecnt个最小的，用倒数第3个加1尝试
						losemaxkey := LoseCntMaxkeyForNext(idcntmap, grp.AllowLoseCnt)
						if losemaxkey != 0 {
							grp.seekfromid = losemaxkey
							goto tryagain2
						} else {
							return false
						}
					}
				case 2:
					for _, gp := range grp.Groups {
						if gp.StepType == 3 {
							gp.seekfromid = maxkey - 1
							if gp.Next() {
								id := gp.GetId()
								if id == maxkey {
									grp.seekfromid = maxkey
									goto tryagain2
								}
							}
						}
					}
					grp.seekfromid = maxkey
					return true
				case 3:
					panic(toolfunc.FileStackError(16) + ":should not have minus with group")
				case 4:
					panic(toolfunc.FileStackError(16) + ":should not have number compare with group")
				default:
					return false
				}
			} else if losecnt <= grp.AllowLoseCnt {
				switch grp.StepType {
				case 1:
					losemaxkey := LoseCntMaxkeyForNext(idcntmap, grp.AllowLoseCnt)
					if losemaxkey != 0 {
						grp.seekfromid = losemaxkey
						goto tryagain2
					} else {
						return false
					}
				case 2:
					if minkey != 0 {
						grp.seekfromid = minkey
						return true
					}
					return false
				default:
					return false
				}
			} else {
				return false
			}
		}
	}
	return false
}

/*
词语分组找，无attribute ID
return iterator after used must close
*/
func (oidb *OrderIndex) SearchByGroup(groupinfo *GroupInfo, newtoold bool) *SearchByGroupIterator {
	ido := NewSearchByGroupIterator(newtoold, oidb, groupinfo, true)
	if ido == nil {
		return nil
	}
	return ido
}

/*
示例格式：
size>33
是否是网页
是否是mp3
or:mp3 m4a wma
or:标题词语1 标题词语2

	LinkName词语1 LinkName词语2
	fromurl词语1 fromurl词语2
	内容词语1 内容词语2

-kkks -kdskdkfk -dskjfdskf
return iterator after used must close
*/
func (oidb *OrderIndex) SearchByGroupString(groupstr string, newtoold bool) *SearchByGroupIterator {
	groupinfo := &GroupInfo{StepType: 1}
	lis := strings.Split(groupstr, "\n")
	for si := 0; si < len(lis); si += 1 {
		li := lis[si]
		li = strings.Trim(li, " \r\n\t")
		if li == "" {
			continue
		}
		if strings.HasPrefix(li, "or:") {
			if si+1 < len(lis) {
				if len(lis[si+1]) > 0 && lis[si+1][0] == '\t' {
					//group or
					Groups := &GroupInfo{StepType: 2}
					nohli := li[3:]
				orsecond:
					liseg := strings.Split(nohli, " ")
					names := []string{}
					for _, seg := range liseg {
						seg = strings.Trim(seg, " \r\n\t")
						if seg == "" {
							continue
						}
						names = append(names, seg)
					}
					Groups.Groups = append(Groups.Groups, &GroupInfo{StepType: 1, Names: names})
					if si+1 < len(lis) {
						if len(lis[si+1]) > 0 && lis[si+1][0] == '\t' {
							nohli = lis[si+1][1:]
							si += 1
							goto orsecond
						}
					}
					groupinfo.Groups = append(groupinfo.Groups, Groups)
					continue
				}
			}
			nohli := li[3:]
			liseg := strings.Split(nohli, " ")
			names := []string{}
			for _, seg := range liseg {
				seg = strings.Trim(seg, " \r\n\t")
				if seg == "" {
					continue
				}
				names = append(names, seg)
			}
			groupinfo.Groups = append(groupinfo.Groups, &GroupInfo{StepType: 2, Names: names})
		} else {
			if li[0] == '-' {
				liseg := strings.Split(li, " ")
				names := []string{}
				for _, seg := range liseg {
					seg = strings.Trim(seg, " \r\n\t")
					if seg == "" {
						continue
					}
					if seg[0] == '-' {
						names = append(names, seg[1:])
					} else {
						names = append(names, seg)
					}
				}
				groupinfo.Groups = append(groupinfo.Groups, &GroupInfo{StepType: 3, Names: names})
			} else {
				liseg := strings.Split(li, " ")
				names := []string{}
				is_name_val := false
				for _, seg := range liseg {
					seg = strings.Trim(seg, " \r\n\t")
					if seg == "" {
						continue
					}
					if strings.IndexAny(seg, "<>=") != -1 {
						is_name_val = true
						break
					}
				}
				if is_name_val {
					for _, seg := range liseg {
						seg = strings.Trim(seg, " \r\n\t")
						if seg == "" {
							continue
						}
						if strings.IndexAny(seg, "<>=") != -1 {
							names = append(names, seg)
						}
					}
					groupinfo.Groups = append(groupinfo.Groups, &GroupInfo{StepType: 1, Names: names})
				} else {
					for _, seg := range liseg {
						seg = strings.Trim(seg, " \r\n\t")
						if seg == "" {
							continue
						}
						names = append(names, seg)
					}
					groupinfo.Groups = append(groupinfo.Groups, &GroupInfo{StepType: 1, Names: names})
				}
			}
		}
	}
	//log.Println("orderdataindex64 NewSearchByGroupIterator prepare", groupstr)
	ido := NewSearchByGroupIterator(newtoold, oidb, groupinfo, true)
	//log.Println("orderdataindex64 NewSearchByGroupIterator finish", groupstr)
	if ido == nil {
		return nil
	}
	return ido
}

/*
可以看作多句查找ID
1:name1 name2 name3 name4
2:name1>3 name2<9 name3==999 name4 name5 name6 name7>=82883 name8<=327437  -name9 -name10 3<name11<10 10>name12>3
multi sentence query
return iterator after used must close
*/
func (oidb *OrderIndex) Query(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	oit := NewObjectIterator(objectbitsize, oidb, newtoold, losecnt, true)
	for _, names := range namesls {
		ido := NewIterator(newtoold, oidb, names, false)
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
return iterator after used must close
*/
func (oidb *OrderIndex) Search(names []string, newtoold bool, losecnt int, sentenceidbitsize int) *SearchIterator {
	ido := NewSearchIterator(newtoold, oidb, names, true)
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
	oidb.tempnameidsmu.Lock()
	for key, val := range oidb.tempnameids {
		if oidb.opt.SaveNameIdsToFile == 1 || oidb.opt.SaveNameIdsToFile == 2 {
			for true {
				_, bl := oidb.largeids.Load(key)
				if bl == false {
					break
				}
				time.Sleep(time.Millisecond)
			}
		}
		if oidb.opt.SaveNameIdsToFile == 1 {
			oidb.idsMu.Lock()
			fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY, 0666)
			if fkeye == nil {
				endpos, seeke := fkey.Seek(0, os.SEEK_END)
				if seeke == nil {
					if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
						fkey.Write(val.val)
					} else {
						fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
						fkey.Write(val.val)
						fkey.Sync()
					}
				} else {
					log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "seek error", seeke.Error())
				}
				fkey.Close()
			} else {
				log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "fkeye open error", fkeye.Error())
			}
			delete(oidb.tempnameids, key)
			oidb.idsMu.Unlock()
			bytespool.Put(val.val)
			tempnameidsvalpool.Put(val)
			continue
		} else {
			rkey := bytespool.Gen(len(key)+1, 0)
			rkey = append(rkey, []byte(key)...)
			rkey = append(rkey, 0)
			gvbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
			//log.Println("flush last rkey:", rkey)
			oidb.idsMu.Lock()
			// if rkeylogf == nil {
			// 	rkeylogf, _ = os.OpenFile("flushrkey.log", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666)
			// }
			// rkeylogf.Write(rkey)
			valbs, _ := oidb.nameids.GetVal(rkey, gvbuf)
			var memdb *orderthumb.OrderData
			var iddb *orderdata.OrderData
			if len(valbs) == 1 && valbs[0] == 1 { //not memdb
				if oidb.opt.SaveNameIdsToFile == 2 {
					fkey, fkeye := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY, 0666)
					if fkeye == nil {
						endpos, seeke := fkey.Seek(0, os.SEEK_END)
						if seeke == nil {
							if endpos%int64(oidb.opt.UseIDByteCnt) == 0 {
								fkey.Write(val.val)
							} else {
								fkey.Truncate(endpos - endpos%int64(oidb.opt.UseIDByteCnt))
								fkey.Write(val.val)
								fkey.Sync()
							}
						} else {
							log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "seek error", seeke.Error())
						}
						fkey.Close()
					} else {
						log.Println(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), "fkeye open error", fkeye.Error())
					}
					delete(oidb.tempnameids, key)
					oidb.idsMu.Unlock()
					bytespool.Put(val.val)
					tempnameidsvalpool.Put(val)
					bytespool.Put(gvbuf)
					bytespool.Put(rkey)
					continue
				} else {
					iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
					var iddbe error
					iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
					if iddbe != nil {
						panic(toolfunc.FileStackError(16) + ":error")
					}
				}
			} else {
				if oidb.opt.UseSerialIds == 1 {
					if len(valbs)+len(val.val) <= oidb.opt.MemDbMaxBytes {
						if len(val.val)%oidb.opt.UseIDByteCnt != 0 {
							panic(toolfunc.FileStackError(16) + ":error")
						}
						valbs = append(valbs, val.val...)
						oidb.nameids.RemovePush(rkey, valbs, true)
					} else {
						if oidb.opt.SaveNameIdsToFile == 2 {
							keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
							if keyfe == nil {
								keyf.Write(valbs)
								keyf.Write(val.val)
								keyf.Close()
							}
						} else {
							iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
							os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
							var iddbe error
							iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
							if iddbe != nil {
								panic(toolfunc.FileStackError(16) + ":error")
							}
							for valbsi := 0; valbsi < len(valbs); valbsi += oidb.opt.UseIDByteCnt {
								iddb.Push(valbs[valbsi : valbsi+oidb.opt.UseIDByteCnt])
							}
							iddb.Close()
						}
						oidb.nameids.RemovePush(rkey, []byte{1}, true)
					}
				} else {
					memdb, _ = orderthumb.OpenOrderData(valbs, oidb.opt.CompressType, orderthumb.IDBytesOption(oidb.opt.UseIDByteCnt))
				}
			}
			if memdb != nil {
				for i := 0; i < len(val.val); i += oidb.opt.UseIDByteCnt {
					memdb.Push(val.val[i : i+oidb.opt.UseIDByteCnt])
				}
				mbuf := bytespool.Get(1 << oidb.nameids.Opt.Daml)
				var memdbbytes []byte
				if oidb.opt.CompressType == CompressType_Flate {
					memdbbytes = memdb.ToFlateBytes(mbuf)
				} else if oidb.opt.CompressType == CompressType_Lz4 {
					memdbbytes = memdb.ToLz4Bytes(mbuf)
				} else if oidb.opt.CompressType == CompressType_Snappy {
					memdbbytes = memdb.ToSnappyBytes(mbuf)
				} else if oidb.opt.CompressType == CompressType_Zip {
					memdbbytes = memdb.ToZipBytes(mbuf)
				}
				if memdb.IsReachMax() || len(memdbbytes) > oidb.opt.MemDbMaxBytes {
					if oidb.opt.SaveNameIdsToFile == 2 {
						keyf, keyfe := os.OpenFile(oidb.oidbpath+"/fkeyids/"+toolfunc.StdFileNameNoSimplify(key), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0666)
						if keyfe == nil {
							curkey := bytespool.Get(8)[:0]
							b4buf := bytespool.Get(8)
							for true {
								nk, bn := memdb.NextKey(curkey, b4buf, true)
								if bn != nil {
									break
								}
								keyf.Write(nk)
								curkey = curkey[:len(nk)]
								copy(curkey, nk)
							}
							keyf.Close()
							bytespool.Put(curkey)
							bytespool.Put(b4buf)
						}
					} else {
						iddbopt := orderdata.FixKeyLenOption(byte(oidb.opt.UseIDByteCnt))
						os.MkdirAll(oidb.oidbpath+"/nameids/", 0666)
						var iddbe error
						iddb, iddbe = orderdata.OpenOrderData(oidb.oidbpath+"/nameids/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
						if iddbe != nil {
							panic(toolfunc.FileStackError(16) + ":error")
						}
						curkey := bytespool.Get(8)[:0]
						defer bytespool.Put(curkey)
						nxbuf := bytespool.Get(8)
						defer bytespool.Put(nxbuf)
						for true {
							nk, bn := memdb.NextKey(curkey, nxbuf, true)
							if bn != nil {
								break
							}
							iddb.Push(nk)
							curkey = curkey[:len(nk)]
							copy(curkey, nk)
						}
						iddb.Close()
					}
					oidb.nameids.RemovePush(rkey, []byte{1}, true)
				} else {
					//log.Println("flush nameidsdb RemovePush", key, memdbbytes)
					oidb.nameids.RemovePush(rkey, memdbbytes, true)
				}
				bytespool.Put(mbuf)
				memdb.Close()
			} else if iddb != nil {
				for i := 0; i < len(val.val); i += oidb.opt.UseIDByteCnt {
					iddb.Push(val.val[i : i+oidb.opt.UseIDByteCnt])
				}
				iddb.Close()
			}
			delete(oidb.tempnameids, key)
			oidb.idsMu.Unlock()
			bytespool.Put(rkey)
			bytespool.Put(gvbuf)
			bytespool.Put(val.val)
			tempnameidsvalpool.Put(val)
		}
	}
	oidb.tempnameidsmu.Unlock()

	oidb.tempnamevalmu.Lock()
	for key, val := range oidb.tempnameval {
		for true {
			_, bl := oidb.largevals.Load(key)
			if bl == false {
				break
			}
			time.Sleep(time.Millisecond)
		}
		rkey := bytespool.Gen(len(key)+1, 0)
		rkey = append(rkey, []byte(key)...)
		rkey = append(rkey, 0)
		gvbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
		oidb.valsMu.Lock()
		valbts, _ := oidb.namevalues.GetVal(rkey, gvbuf)
		if len(valbts) == 0 {
			rpe := oidb.namevaltype.RemovePush(rkey, val.val[:1], true)
			if rpe != nil {
				log.Println("namevaltype.RemovePush error", rpe)
			}
		}
		vallen := 8
		var valdb *orderdata.OrderData
		var memdb *orderthumb.OrderData
		if val.val[0] <= 2 {
			vallen = 4
			if len(valbts) == 1 && valbts[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(4)

				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
			} else {

				memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, orderthumb.ID4BytesOption())
			}
		} else {
			if len(valbts) == 1 && valbts[0] == 1 {
				iddbopt := orderdata.FixKeyLenOption(8)

				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), iddbopt)
			} else {
				memdb, _ = orderthumb.OpenOrderData(valbts, oidb.opt.CompressType, orderthumb.ID8BytesOption())
			}
		}
		if memdb != nil {
			for i := 1; i < len(val.val); i += vallen {
				memdb.Push(val.val[i : i+vallen])
			}
			mbuf := bytespool.Get(1 << oidb.namevalues.Opt.Daml)
			var memdbbytes []byte
			if oidb.opt.CompressType == CompressType_Flate {
				memdbbytes = memdb.ToFlateBytes(mbuf)
			} else if oidb.opt.CompressType == CompressType_Lz4 {
				memdbbytes = memdb.ToLz4Bytes(mbuf)
			} else if oidb.opt.CompressType == CompressType_Snappy {
				memdbbytes = memdb.ToSnappyBytes(mbuf)
			} else if oidb.opt.CompressType == CompressType_Zip {
				memdbbytes = memdb.ToZipBytes(mbuf)
			}
			if memdb.IsReachMax() || len(memdbbytes) > 1<<oidb.namevalues.Opt.Daml-4-orderdata.CompressGrow(byte(oidb.opt.CompressType), oidb.namevalues.Opt.Daml) {
				var valdbopt *orderdata.Option
				if vallen == 4 {
					valdbopt = orderdata.FixKeyLenOption(4)
				} else {
					valdbopt = orderdata.FixKeyLenOption(8)
				}
				os.MkdirAll(oidb.oidbpath+"/namevals/", 0666)
				valdb, _ = orderdata.OpenOrderData(oidb.oidbpath+"/namevals/"+toolfunc.StdFileNameNoSimplify(key), valdbopt)
				curkey := bytespool.Get(8)[:0]
				ckbuf := bytespool.Get(8)
				for true {
					nk, bn := memdb.NextKey(curkey, ckbuf, true)
					if bn != nil {
						break
					}
					valdb.Push(nk)
					curkey = curkey[:len(nk)]
					copy(curkey, nk)
				}
				bytespool.Put(curkey)
				bytespool.Put(ckbuf)
				valdb.Close()
				//log.Println("oidb.nameids.RemovePush", rkey, 1)
				oidb.namevalues.RemovePush(rkey, []byte{1}, true)
			} else {
				//log.Println("flush namevalues removepush:", key, memdbbytes)
				oidb.namevalues.RemovePush(rkey, memdbbytes, true)
			}
			bytespool.Put(mbuf)
			memdb.Close()
		} else if valdb != nil {
			for i := 1; i < len(val.val); i += vallen {
				valdb.Push(val.val[i : i+vallen])
			}
			valdb.Close()
		}
		delete(oidb.tempnameval, key)
		oidb.valsMu.Unlock()
		bytespool.Put(rkey)
		bytespool.Put(gvbuf)
		bytespool.Put(val.val)
		tempnamevalvalpool.Put(val)
	}
	oidb.tempnamevalmu.Unlock()

	for true {
		largeidssize := 0
		oidb.largeids.Range(func(k, v interface{}) bool {
			largeidssize += 1
			return false
		})
		if largeidssize > 0 {
			time.Sleep(time.Millisecond)
		} else {
			break
		}
	}

	for true {
		largeidssize := 0
		oidb.largevals.Range(func(k, v interface{}) bool {
			largeidssize += 1
			return false
		})
		if largeidssize > 0 {
			time.Sleep(time.Millisecond)
		} else {
			break
		}
	}

	if oidb.nameids != nil {
		oidb.nameids.Flush()
	}
	oidb.namevalues.Flush()
	oidb.namevaltype.Flush()
	return true
}

func (oidb *OrderIndex) CanClose() bool {
	return true
	// if len(oidb.path_orderfdb) == 0 {
	// 	return true
	// }
	// return false
}

func (oidb *OrderIndex) Close() {
	oidb.quitc <- true
	oidb.Flush()
	oidb.quit_All.Store(true) //must after Flush
	if oidb.nameids != nil {
		oidb.nameids.Close()
		oidb.nameids = nil
	}
	oidb.namevalues.Close()
	oidb.namevaltype.Close()
	oidb.pathlockid.Unlock()
	oidb.namevalues = nil
	oidb.namevaltype = nil
}

func (oidb *OrderIndex) IsClosed() bool {
	if oidb != nil && (oidb.nameids == nil || oidb.namevalues == nil || oidb.namevaltype == nil) {
		return true
	}
	return false
}

func Clear(orderindexpath string) error {
	os.RemoveAll(orderindexpath)
	time.Sleep(50 * time.Millisecond)
	return nil
}

// id保存类型为逐渐增大ID,则FKeyids中ID文件可能重复，也可能大的ID在前面，所以需要这个函数；
func CorrectFkeyids(orderindexdbpath string) error {
	orderindexdbpath = toolfunc.StdDir(orderindexdbpath)
	dbindexpath := orderindexdbpath
	ctt1, _ := ioutil.ReadFile(dbindexpath + "orderdataindex.option")
	ctt1s := string(ctt1)
	if strings.Index(ctt1s, `"SaveNameIdsToFile":`) == -1 {
		return errors.New("orderdataindexdb option file index UseIDByteCnt error.")
	}
	SaveNameIdsToFile := toolfunc.Atoi(ctt1s[strings.Index(ctt1s, `"SaveNameIdsToFile":`)+len(`"SaveNameIdsToFile":`):])
	if SaveNameIdsToFile != 2 {
		return errors.New("orderdataindexdb SaveNameIdsToFile is not 2 type error.")
	}
	if strings.Index(ctt1s, `"UseIDByteCnt":`) == -1 {
		return errors.New("orderdataindexdb option file index UseIDByteCnt error.")
	}
	bytecnt := toolfunc.Atoi(ctt1s[strings.Index(ctt1s, `"UseIDByteCnt":`)+len(`"UseIDByteCnt":`):])
	files, _ := os.ReadDir(dbindexpath + "fkeyids")
	for _, fi := range files {
		ctt2, _ := ioutil.ReadFile(dbindexpath + "fkeyids/" + fi.Name())
		maxid := uint64(0)
		for i := 0; i < len(ctt2); i += bytecnt {
			curid := toolfunc.Bytes5Uint64(ctt2[i : i+bytecnt])
			if curid <= maxid {
				toolfunc.QuickSortBytesUint64Seg(ctt2, bytecnt, 0, len(ctt2)/bytecnt-1)
				//去除重复
				prema := uint64(0)
				samecnt := 0
				for j := 0; j < len(ctt2); j += bytecnt {
					curid1 := toolfunc.Bytes5Uint64(ctt2[j : j+bytecnt])
					if curid1 > prema {
						prema = curid1
					} else if curid1 == prema {
						ctt2 = append(ctt2[:j], ctt2[j+bytecnt:]...)
						j -= bytecnt
						samecnt += 1
					} else {
						panic(toolfunc.FileStackError(16) + ":QuickSortBytesUint64Seg sorted data have error.")
					}
				}
				log.Println("rewrite key file:", dbindexpath+"fkeyids/"+fi.Name())
				ioutil.WriteFile(dbindexpath+"fkeyids/"+fi.Name(), ctt2, 0666)
				break
			} else {
				maxid = curid
			}
		}
	}
	return nil
}
