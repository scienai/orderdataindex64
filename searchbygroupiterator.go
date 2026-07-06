package orderdataindex64

import (
	"fmt"
	"log"
	"reflect"
	"strings"
	"sync"

	"github.com/scienai/orderdata"
	"github.com/scienai/orderthumb"
	"github.com/scienai/toolfunc"
)

type SearchByGroupIterator struct {
	odb                 *OrderIndex
	names               []string
	ctnnames            []string
	containindexlist    []interface{}
	containindexlastkey sync.Map
	excludeindexlist    []interface{}
	ind_name            sync.Map
	newtoold            bool
	containcnt          int
	excludecnt          int
	seekfromid          uint64
	sentenceidbitsize   int
	groupinfo           *GroupInfo
	lockIdsValsMu       bool
}

func everyGroupSetNewToOld(grp *GroupInfo, newtoold bool) {
	grp.newtoold = newtoold
	if newtoold {
		grp.seekfromid = ^uint64(0)
	} else {
		grp.seekfromid = 0
	}
	for _, group := range grp.Groups {
		everyGroupSetNewToOld(group, newtoold)
	}
}

func everyGroupSetSeekFromId(grp *GroupInfo, fromid uint64) {
	grp.seekfromid = fromid
	for _, group := range grp.Groups {
		everyGroupSetSeekFromId(group, fromid)
	}
}

func everyGroupSetOdb(grp *GroupInfo, odb *OrderIndex) {
	grp.odb = odb
	for _, group := range grp.Groups {
		everyGroupSetOdb(group, odb)
	}
}

func NewSearchByGroupIterator(newtoold bool, odb *OrderIndex, groupinfo *GroupInfo, lockIdsValsMu bool) *SearchByGroupIterator {
	ido := &SearchByGroupIterator{newtoold: newtoold, odb: odb, groupinfo: groupinfo}

	if lockIdsValsMu == true {
		ido.lockIdsValsMu = lockIdsValsMu
		odb.idsMu.Lock()
		odb.valsMu.Lock()
	}

	//log.Println("everyGroupSetNewToOld prepare")

	everyGroupSetNewToOld(groupinfo, newtoold)
	//log.Println("everyGroupSetNewToOld finish")
	everyGroupSetOdb(groupinfo, odb)
	//log.Println("everyGroupSetOdb finish")
	if newtoold == false {
		ido.seekfromid = 0
	} else {
		ido.seekfromid = ^uint64(0)
	}
	return ido
}

// if have object id.it can find object's sentence
func (ido *SearchByGroupIterator) SetSeekFrom(fromid uint64) bool {
	everyGroupSetSeekFromId(ido.groupinfo, fromid)
	return true
}

func (ido *SearchByGroupIterator) addContainEqualIndex(indexname string) bool {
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

func (ido *SearchByGroupIterator) addValueContainIndex(odb *OrderIndex, valnamels []string) bool {
	nvi := &NameValIndex{odb: odb}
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
	ido.ind_name.Store(len(ido.containindexlist), "~namevalueindex")
	ido.containindexlist = append(ido.containindexlist, nvi)
	return true
}

func (ido *SearchByGroupIterator) addExcludeEqualIndex(indexname string) bool {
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

func (ido *SearchByGroupIterator) indexReset(indexdb interface{}) bool {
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

func (ido *SearchByGroupIterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := ido.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func (ido *SearchByGroupIterator) Reset() bool {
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

func (ido *SearchByGroupIterator) Close() bool {
	//log.Println("SearchByGroupIterator Close", ido.names)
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
				indexname = ido.containindexlist[ind].(*NameValIndex).namels[i]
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
	for _, gp := range ido.groupinfo.Groups {
		for _, gp2 := range gp.Groups {
			gp2.Close()
		}
		if gp.namebaseit != nil {
			gp.namebaseit.Close()
		}
		if gp.names_or_it != nil {
			gp.names_or_it.Close()
		}
	}

	if ido.lockIdsValsMu == true {
		ido.odb.valsMu.Unlock()
		ido.odb.idsMu.Unlock()
		ido.lockIdsValsMu = false
	}

	//log.Println("SearchByGroupIterator Close if ido.needIdsValsUnlock finish")
	return true
}

func (ido *SearchByGroupIterator) Next() bool {
	if len(ido.groupinfo.Groups) == 0 {
		if len(ido.groupinfo.Names) > 0 {
			switch ido.groupinfo.StepType {
			case 1: //and
				if ido.groupinfo.namebaseit == nil {
					ido.groupinfo.namebaseit = NewIterator(ido.newtoold, ido.odb, ido.groupinfo.Names, false)
				}
				if ido.newtoold == false {
					foundid := ido.groupinfo.namebaseit.nextId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				} else {
					foundid := ido.groupinfo.namebaseit.previousId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				}
			case 2: //or
				if ido.groupinfo.names_or_it == nil {
					ido.groupinfo.names_or_it = NewOrIterator(ido.newtoold, ido.odb, ido.groupinfo.Names, false)
				}
				if ido.newtoold == false {
					foundid := ido.groupinfo.names_or_it.nextId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				} else {
					foundid := ido.groupinfo.names_or_it.previousId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				}
			case 3: //minus
				panic(toolfunc.FileStackError(16) + ":should not have minus name in root")
			case 4:
				if ido.groupinfo.namebaseit == nil {
					ido.groupinfo.namebaseit = NewIterator(ido.newtoold, ido.odb, ido.groupinfo.Names, false)
				}
				if ido.newtoold == false {
					foundid := ido.groupinfo.namebaseit.nextId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				} else {
					foundid := ido.groupinfo.namebaseit.previousId(ido.seekfromid)
					if foundid == 0 || ido.seekfromid == foundid {
						return false
					}
					ido.seekfromid = foundid
					return true
				}
			default:
				return false
			}
		} else {
			return false
		}
	} else {
		if ido.newtoold {
		tryagain1:
			idcntmap := make(map[uint64]int, 0)
			losecnt := 0
			for _, gp := range ido.groupinfo.Groups {
				gp.SetSeekFrom(ido.seekfromid)
			}
			minusgpcnt := 0
			for _, gp := range ido.groupinfo.Groups {
				if gp.StepType == 1 || gp.StepType == 2 || gp.StepType == 4 {
					if gp.Next() {
						if gp.namebaseit != nil && len(gp.namebaseit.valnamels) > 0 {
							if gp.namebaseit.needSeekFromId != 0 {
								ido.seekfromid = gp.namebaseit.needSeekFromId
								goto tryagain1
							}
						}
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
			if losecnt == ido.groupinfo.AllowLoseCnt {
				switch ido.groupinfo.StepType {
				case 1:
					if maxcnt == len(ido.groupinfo.Groups)-minusgpcnt-ido.groupinfo.AllowLoseCnt {
						for _, gp := range ido.groupinfo.Groups {
							if gp.StepType == 3 {
								gp.seekfromid = maxcntkey + 1
								if gp.Next() {
									id := gp.GetId()
									if id == maxcntkey {
										ido.seekfromid = maxcntkey
										goto tryagain1
									}
								}
							}
						}
						ido.seekfromid = maxcntkey
						return true
					} else {
						//去掉losecnt个最小的，用倒数第3个加1尝试
						losemaxkey := LoseCntMaxkeyForPrevious(idcntmap, ido.groupinfo.AllowLoseCnt)
						if losemaxkey != 0 {
							ido.seekfromid = losemaxkey
							goto tryagain1
						} else {
							return false
						}
					}
				case 2:
					for _, gp := range ido.groupinfo.Groups {
						if gp.StepType == 3 {
							gp.seekfromid = maxkey + 1
							if gp.Next() {
								id := gp.GetId()
								if id == maxkey {
									ido.seekfromid = maxkey
									goto tryagain1
								}
							}
						}
					}
					ido.seekfromid = maxkey
					return true
				case 3:
					panic(toolfunc.FileStackError(16) + ":should not have minus with group")
				case 4:
					panic(toolfunc.FileStackError(16) + ":should not have number compare with group")
				default:
					return false
				}
			} else if losecnt <= ido.groupinfo.AllowLoseCnt {
				switch ido.groupinfo.StepType {
				case 1:
					losemaxkey := LoseCntMaxkeyForPrevious(idcntmap, ido.groupinfo.AllowLoseCnt)
					if losemaxkey != 0 {
						ido.seekfromid = losemaxkey
						goto tryagain1
					} else {
						return false
					}
				case 2:
					if maxkey != 0 {
						ido.seekfromid = maxkey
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
			for _, gp := range ido.groupinfo.Groups {
				switch gp.StepType {
				case 1:
					if len(gp.Names) > 0 && gp.namebaseit == nil {
						gp.namebaseit = NewIterator(gp.newtoold, gp.odb, gp.Names, false)
					}
				case 2:
					if len(gp.Names) > 0 && gp.names_or_it == nil {
						gp.names_or_it = NewOrIterator(gp.newtoold, gp.odb, gp.Names, false)
					}
				case 3:
					if len(gp.Names) > 0 && gp.names_or_it == nil {
						gp.names_or_it = NewOrIterator(gp.newtoold, gp.odb, gp.Names, false)
					}
				case 4:
					if len(gp.Names) > 0 && gp.namebaseit == nil {
						gp.namebaseit = NewIterator(gp.newtoold, gp.odb, gp.Names, false)
					}
				default:
					panic(toolfunc.FileStackError(16) + ":unknow id error")
				}
				gp.SetSeekFrom(ido.seekfromid)
			}
			minusgpcnt := 0
			for _, gp := range ido.groupinfo.Groups {
				if gp.StepType == 1 || gp.StepType == 2 || gp.StepType == 4 {
					if gp.Next() {
						if gp.namebaseit != nil && len(gp.namebaseit.valnamels) > 0 {
							if gp.namebaseit.needSeekFromId != 0 {
								ido.seekfromid = gp.namebaseit.needSeekFromId
								goto tryagain2
							}
						}
						id := gp.GetId()
						idcntmap[id] += 1
					} else {
						losecnt += 1
					}
				} else if gp.StepType == 3 {
					minusgpcnt += 1
				} else {
					fmt.Println("StepType", gp.StepType)
					panic(toolfunc.FileStackError(16) + ":StepType error")
				}
			}
			minkey, maxkey, maxcntkey, maxcnt, _, _ := nonezeromaxcnt(idcntmap)
			if losecnt == ido.groupinfo.AllowLoseCnt {
				switch ido.groupinfo.StepType {
				case 1:
					if maxcnt == len(ido.groupinfo.Groups)-minusgpcnt-ido.groupinfo.AllowLoseCnt {
						for _, gp := range ido.groupinfo.Groups {
							if gp.StepType == 3 {
								gp.seekfromid = maxcntkey - 1
								if gp.Next() {
									id := gp.GetId()
									if id == maxcntkey {
										ido.seekfromid = maxcntkey
										goto tryagain2
									}
								}
							}
						}
						ido.seekfromid = maxcntkey
						return true
					} else {
						//去掉losecnt个最小的，用倒数第3个加1尝试
						losemaxkey := LoseCntMaxkeyForNext(idcntmap, ido.groupinfo.AllowLoseCnt)
						if losemaxkey != 0 {
							ido.seekfromid = losemaxkey
							goto tryagain2
						} else {
							return false
						}
					}
				case 2:
					for _, gp := range ido.groupinfo.Groups {
						if gp.StepType == 3 {
							gp.seekfromid = maxkey - 1
							if gp.Next() {
								id := gp.GetId()
								if id == maxkey {
									ido.seekfromid = maxkey
									goto tryagain2
								}
							}
						}
					}
					ido.seekfromid = maxkey
					return true
				case 3:
					panic(toolfunc.FileStackError(16) + ":should not have minus with group")
				case 4:
					panic(toolfunc.FileStackError(16) + ":should not have number compare with group")
				default:
					return false
				}
			} else if losecnt <= ido.groupinfo.AllowLoseCnt {
				switch ido.groupinfo.StepType {
				case 1:
					losemaxkey := LoseCntMaxkeyForNext(idcntmap, ido.groupinfo.AllowLoseCnt)
					if losemaxkey != 0 {
						ido.seekfromid = losemaxkey
						goto tryagain2
					} else {
						return false
					}
				case 2:
					if minkey != 0 {
						ido.seekfromid = minkey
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

func (ido *SearchByGroupIterator) GetId() uint64 {
	return ido.seekfromid
}
