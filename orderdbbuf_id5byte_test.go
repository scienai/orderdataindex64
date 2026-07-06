package orderdataindex64

import (
	"fmt"
	_ "net/http/pprof"
	"testing"
	"time"
)

func TestId5BytesId5BytesIndexAndFind(t *testing.T) {
	// go func() {
	// 	http.ListenAndServe("0.0.0.0:80", nil)
	// }()
	Clear("TestId5Bytesdb/TestId5Bytesindexandfind")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/TestId5Bytesindexandfind", opt)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1, []string{"aa", "bb", "cc"})
	oidb.SetList(2, []string{"ee", "ff", "cc"})
	oidb.SetList(3, []string{"uu", "oo", "kk"})
	oidb.Flush()
	fndcnt := 0
	fmt.Println("oidb.Find 1")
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
	fmt.Println("oidb.Find 2")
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

	oidb.SetNameValue(10, "height", int32(12), false)
	oidb.SetNameValue(11, "height", int32(14), false)
	oidb.SetNameValue(12, "height", int32(17), false)
	oidb.SetNameValue(13, "height", int32(27), false)
	oidb.SetNameValue(14, "height", int32(37), false)
	oidb.SetNameValue(15, "height", int32(47), false)

	oidb.SetNameValue(10, "price", float32(3.9), false)
	oidb.SetNameValue(11, "price", float32(4.3), false)
	oidb.SetNameValue(12, "price", float32(5.8), false)
	oidb.SetNameValue(13, "price", float32(6.9), false)
	oidb.SetNameValue(14, "price", float32(7.2), false)
	oidb.SetNameValue(15, "price", float32(8.9), false)

	oidb.SetNameValue(10, "year", float32(2000), false)
	oidb.SetNameValue(11, "year", float32(2000), false)
	oidb.SetNameValue(12, "year", float32(2000), false)
	oidb.SetNameValue(13, "year", float32(2000), false)
	oidb.SetNameValue(14, "year", float32(2000), false)
	oidb.SetNameValue(15, "year", float32(2003), false)

	fmt.Println("oidb.Flush() 76")
	oidb.Flush()
	time.Sleep(3 * time.Second)

	fmt.Println("oidb.Find 3")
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
	it.Close()

	fmt.Println("oidb.Find 4")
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

func TestId5BytesCanLoseSome(t *testing.T) {
	Clear("TestId5Bytesdb/canlosesome")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/canlosesome", opt)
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

func TestId5BytesObjectFind(t *testing.T) {
	Clear("TestId5Bytesdb/canlosesome")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/canlosesome", opt)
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

	oit := oidb.Query([][]string{[]string{"oo", "sd"}, []string{"44", "22"}}, 32, true, 0)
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

func TestId5BytesFullTextSearch(t *testing.T) {
	Clear("TestId5Bytesdb/fullTestId5Bytesdb")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/fullTestId5Bytesdb", opt)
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

func TestId5BytesFullTextSearchNext(t *testing.T) {
	Clear("TestId5Bytesdb/fullTestId5Bytesdb")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/fullTestId5Bytesdb", opt)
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

func TestId5BytesFullTextSearchNext2(t *testing.T) {
	Clear("TestId5Bytesdb/fullTestId5Bytesdb")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/fullTestId5Bytesdb", opt)
	if oidber != nil {
		panic(oidber)
	}
	oidb.SetList(1<<8|1, []string{"aa", "oo", "cc", "sd"})
	oidb.SetList(1<<8|2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetList(1<<8|3, []string{"uu", "oo", "kk", "jd"})
	oidb.SetNameValue(1<<8|4, "time", uint32(33), true)
	oidb.SetList(2<<8|1, []string{"uu", "kk", "oo", "sd"})
	oidb.SetList(2<<8|2, []string{"99", "44", "22", "jisz"})
	oidb.SetNameValue(2<<8|4, "time", uint32(30), true)
	oidb.SetList(3<<8|3, []string{"884", "sd", "kc", "pp", "kk", "iz"})
	oidb.SetList(3<<8|1, []string{"ix", "ee", "44", "oo", "22"})
	oidb.SetNameValue(3<<8|4, "time", uint32(40), true)
	oidb.Flush()

	oit := oidb.Search([]string{"oo", "sd", "ee", "kc", "time==40"}, false, 0, 8)
	cnt := 0
	for oit.Next() {
		objid := oit.GetId() >> 8
		if objid != 3 {
			fmt.Println("objid", objid)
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

func TestId5BytesSearchByGroup(t *testing.T) {
	Clear("TestId5Bytesdb/searchbygroup")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/searchbygroup", opt)
	if oidber != nil {
		panic(oidber)
	}

	oidb.SetList(1, []string{"是否是网页", "是否是mp3", "mp3", "m4a", "wma", "标题词语1", "标题词语2", "标题词语3", "URL词语1", "URL词语2", "后缀名1", "后缀名2", "fromtag", "fromurlWord1", "fromurlWord2", "linknameWord1", "linkNameWord2", "size>333", "日期1", "日期2", "日期3", "", "内容词语1", "内容词语2", "标题词语1", "标题词语2", "LinkName词语1", "LinkName词语2", "fromurl词语1", "fromurl词语2", "内容词语1", "内容词语2"})
	oidb.SetList(2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetNameValue(1, "size", int64(838), false)
	oidb.Flush()

	gi := &GroupInfo{StepType: 1, Groups: []*GroupInfo{&GroupInfo{StepType: 4, Names: []string{"size>33"}}, &GroupInfo{StepType: 1, Names: []string{"是否是网页"}}, &GroupInfo{StepType: 1, Names: []string{"是否是mp3"}}, &GroupInfo{StepType: 2, Names: []string{"mp3", "m4a", "wma"}}, &GroupInfo{StepType: 2, Groups: []*GroupInfo{&GroupInfo{StepType: 1, Names: []string{"标题词语1", "标题词语2"}}, &GroupInfo{StepType: 1, Names: []string{"LinkName词语1", "LinkName词语2"}}, &GroupInfo{StepType: 1, Names: []string{"fromurl词语1", "fromurl词语2"}}, &GroupInfo{StepType: 1, Names: []string{"内容词语1", "内容词语2"}}}}}}

	oit := oidb.SearchByGroup(gi, false)
	if oit == nil {
		panic("nil error")
	}
	oit.SetSeekFrom(0)
	cnt := 0
	for oit.Next() {
		objid := oit.GetId()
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

	Clear("TestId5Bytesdb/searchbygroup")
}

func TestId5BytesSearchByGroupString(t *testing.T) {
	Clear("TestId5Bytesdb/searchbygroup")
	opt := Id40BitOption()
	oidb, oidber := OpenOrderIndex("TestId5Bytesdb/searchbygroup", opt)
	if oidber != nil {
		panic(oidber)
	}

	oidb.SetList(1, []string{"是否是网页", "是否是mp3", "mp3", "m4a", "wma", "标题词语1", "标题词语2", "标题词语3", "URL词语1", "URL词语2", "后缀名1", "后缀名2", "fromtag", "fromurlWord1", "fromurlWord2", "linknameWord1", "linkNameWord2", "size>333", "日期1", "日期2", "日期3", "", "内容词语1", "内容词语2", "标题词语1", "标题词语2", "LinkName词语1", "LinkName词语2", "fromurl词语1", "fromurl词语2", "内容词语1", "内容词语2"})
	oidb.SetList(2, []string{"ee", "ff", "cc", "kc"})
	oidb.SetNameValue(1, "size", int64(838), false)
	oidb.Flush()

	oit := oidb.SearchByGroupString(`size>33
是否是网页
是否是mp3
or:mp3 m4a wma
or:标题词语1 标题词语2
	LinkName词语1 LinkName词语2
	fromurl词语1 fromurl词语2
	内容词语1 内容词语2
-kkks -kdskdkfk -dskjfdskf
`, false)
	if oit == nil {
		panic("nil error")
	}
	oit.SetSeekFrom(0)
	cnt := 0
	for oit.Next() {
		objid := oit.GetId()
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

	Clear("TestId5Bytesdb/searchbygroup")
}
