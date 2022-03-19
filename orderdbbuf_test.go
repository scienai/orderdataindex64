package orderdataindex64

import (
	"fmt"
	_ "net/http/pprof"
	"testing"
)

func TestIndexAndFind(t *testing.T) {
	// go func() {
	// 	http.ListenAndServe("0.0.0.0:80", nil)
	// }()
	Clear("testdb/testindexandfind")
	oidb, oidber := OpenOrderIndex("testdb/testindexandfind", nil)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1, []string{"aa", "bb", "cc"})
	oidb.SetList(2, []string{"ee", "ff", "cc"})
	oidb.SetList(3, []string{"uu", "oo", "kk"})
	oidb.Flush()
	fndcnt := 0
	it := oidb.Find([]string{"aa", "cc"}, true, 0)
	for it.Next() {
		if it.GetId() != 1 {
			panic("found id index error")
		}
		fndcnt += 1
	}
	it.Close()
	if fndcnt != 1 {
		fmt.Println("fndcnt", fndcnt)
		panic("found count error")
	}

	fndids := []uint64{}
	it = oidb.Find([]string{"cc"}, true, 0)
	for it.Next() {
		fndids = append(fndids, it.GetId())
	}
	it.Close()
	if len(fndids) != 2 {
		panic("found ids count error")
	}

	oidb.SetList(10, []string{"aa", "bb", "cc"})
	oidb.SetList(11, []string{"ee", "ff", "cc"})
	oidb.SetList(12, []string{"uu", "oo", "kk"})
	oidb.SetList(13, []string{"aa", "bb", "cc"})
	oidb.SetList(14, []string{"ee", "ff", "cc"})
	oidb.SetList(15, []string{"uu", "oo", "kk"})

	oidb.SetNameValue(10, "height", int32(12))
	oidb.SetNameValue(11, "height", int32(14))
	oidb.SetNameValue(12, "height", int32(17))
	oidb.SetNameValue(13, "height", int32(27))
	oidb.SetNameValue(14, "height", int32(37))
	oidb.SetNameValue(15, "height", int32(47))

	oidb.SetNameValue(10, "price", float32(3.9))
	oidb.SetNameValue(11, "price", float32(4.3))
	oidb.SetNameValue(12, "price", float32(5.8))
	oidb.SetNameValue(13, "price", float32(6.9))
	oidb.SetNameValue(14, "price", float32(7.2))
	oidb.SetNameValue(15, "price", float32(8.9))

	oidb.SetNameValue(10, "year", float32(2000))
	oidb.SetNameValue(11, "year", float32(2000))
	oidb.SetNameValue(12, "year", float32(2000))
	oidb.SetNameValue(13, "year", float32(2000))
	oidb.SetNameValue(14, "year", float32(2000))
	oidb.SetNameValue(15, "year", float32(2003))

	oidb.Flush()

	it = oidb.Find([]string{"price<=7.2", "height>17", "year==2000", "cc"}, false, 0)
	ccnt := 0
	for it.Next() {
		fmt.Println("range iterator found id:", it.GetId())
		ccnt += 1
		if !(it.GetId() == 13 || it.GetId() == 14) {
			fmt.Println("getid", it.GetId())
			panic("error")
		}
	}
	if ccnt != 2 {
		fmt.Println("ccnt", ccnt)
		panic("error")
	}

	it = oidb.Find([]string{"price<=7.2", "height>17", "year==2000", "cc"}, true, 0)
	ccnt = 0
	for it.Next() {
		fmt.Println("range iterator found id:", it.GetId())
		ccnt += 1
		if !(it.GetId() == 13 || it.GetId() == 14) {
			fmt.Println("getid", it.GetId())
			panic("error")
		}
	}
	if ccnt != 2 {
		fmt.Println("ccnt", ccnt)
		panic("error")
	}

	oidb.Close()
}

func TestCanLoseSome(t *testing.T) {
	Clear("testdb/canlosesome")
	oidb, oidber := OpenOrderIndex("testdb/canlosesome", nil)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1, []string{"aa", "bb", "cc", "kc"})
	oidb.SetList(2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetList(3, []string{"uu", "oo", "kk", "jd"})
	oidb.SetList(4, []string{"uu", "kk", "oo", "sd"})
	oidb.SetList(5, []string{"99", "44", "22", "jisz"})
	oidb.SetList(6, []string{"884", "pp", "kk", "iz"})
	oidb.SetList(7, []string{"ix", "hh", "oo", "ic"})

	oidb.Flush()
	fndcnt := 0
	it := oidb.Find([]string{"uu", "22"}, true, 1)
	for it.Next() {
		fmt.Println("getid", it.GetId())
		fndcnt += 1
	}
	it.Close()
	fmt.Println("fndcnt", fndcnt)

	fndcnt = 0
	it = oidb.Find([]string{"uu", "oo", "ic"}, false, 1)
	for it.Next() {
		fmt.Println("getid2", it.GetId())
		id := it.GetId()
		if !(id == 3 || id == 4 || id == 7) {
			panic("error")
		}
		fndcnt += 1
	}
	if fndcnt != 3 {
		panic("error")
	}
	it.Close()
	fmt.Println("fndcnt", fndcnt)

	oidb.Close()
}

func TestObjectFind(t *testing.T) {
	Clear("testdb/canlosesome")
	oidb, oidber := OpenOrderIndex("testdb/canlosesome", nil)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1<<8|1, []string{"aa", "oo", "cc", "sd"})
	oidb.SetList(1<<8|2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetList(1<<8|3, []string{"uu", "oo", "kk", "jd"})
	oidb.SetList(2<<8|1, []string{"uu", "kk", "oo", "sd"})
	oidb.SetList(2<<8|2, []string{"99", "44", "22", "jisz"})
	oidb.SetList(3<<8|3, []string{"884", "pp", "kk", "iz"})
	oidb.SetList(3<<8|1, []string{"ix", "44", "oo", "22"})
	oidb.Flush()

	oit := oidb.Query([][]string{[]string{"oo", "sd"}, []string{"44", "22"}}, 56, true, 0)
	cnt := 0
	for oit.Next() {
		objid := oit.GetObjectId()
		if objid != 2 {
			panic("error")
		}
		fmt.Println(objid)
		cnt++
	}
	if cnt == 0 {
		panic("error")
	}
	oit.Close()

	oidb.Close()
}

func TestFullTextSearch(t *testing.T) {
	Clear("testdb/fulltestdb")
	oidb, oidber := OpenOrderIndex("testdb/fulltestdb", nil)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1<<8|1, []string{"aa", "oo", "cc", "sd"})
	oidb.SetList(1<<8|2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetList(1<<8|3, []string{"uu", "oo", "kk", "jd"})
	oidb.SetList(2<<8|1, []string{"uu", "kk", "oo", "sd"})
	oidb.SetList(2<<8|2, []string{"99", "44", "22", "jisz"})
	oidb.SetList(3<<8|3, []string{"884", "pp", "kk", "iz"})
	oidb.SetList(3<<8|1, []string{"ix", "44", "oo", "22"})
	oidb.Flush()

	oit := oidb.Search([]string{"oo", "sd", "ee", "kc"}, true, 0, 8)
	cnt := 0
	for oit.Next() {
		objid := oit.GetId() >> 8
		if objid != 1 {
			panic("error")
		}
		fmt.Println(objid)
		cnt++
	}
	if cnt == 0 {
		panic("error")
	}
	oit.Close()

	oidb.Close()
}

func TestFullTextSearchNext(t *testing.T) {
	Clear("testdb/fulltestdb")
	oidb, oidber := OpenOrderIndex("testdb/fulltestdb", nil)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1<<8|1, []string{"aa", "oo", "cc", "sd"})
	oidb.SetList(1<<8|2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetList(1<<8|3, []string{"uu", "oo", "kk", "jd"})
	oidb.SetList(2<<8|1, []string{"uu", "kk", "oo", "sd"})
	oidb.SetList(2<<8|2, []string{"99", "44", "22", "jisz"})
	oidb.SetList(3<<8|3, []string{"884", "pp", "kk", "iz"})
	oidb.SetList(3<<8|1, []string{"ix", "44", "oo", "22"})
	oidb.Flush()

	oit := oidb.Search([]string{"oo", "sd", "ee", "kc"}, false, 0, 8)
	cnt := 0
	for oit.Next() {
		objid := oit.GetId() >> 8
		if objid != 1 {
			panic("error")
		}
		fmt.Println(objid)
		cnt++
	}
	if cnt == 0 {
		panic("error")
	}
	oit.Close()

	oidb.Close()
}
