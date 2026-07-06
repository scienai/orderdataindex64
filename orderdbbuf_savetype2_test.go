package orderdataindex64

import (
	"fmt"
	_ "net/http/pprof"
	"testing"
	"time"
)

func TestDirectSaveIdBytes(t *testing.T) {
	// go func() {
	// 	http.ListenAndServe("0.0.0.0:80", nil)
	// }()
	Clear("testdb/testindexandfind")
	opt := Id32BitOption()
	opt.SaveNameIdsToFile = 2
	opt.MemDbMaxBytes = 2 * opt.UseIDByteCnt //more than id save to file
	opt.UseSerialIds = 1
	oidb, oidber := OpenOrderIndex("testdb/testindexandfind", opt)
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

func TestSaveType2(t *testing.T) {
	// go func() {
	// 	http.ListenAndServe("0.0.0.0:80", nil)
	// }()
	Clear("testdb/testindexandfind")
	opt := Id32BitOption()
	opt.SaveNameIdsToFile = 2
	opt.MemDbMaxBytes = opt.UseIDByteCnt //more than id save to file
	oidb, oidber := OpenOrderIndex("testdb/testindexandfind", opt)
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
