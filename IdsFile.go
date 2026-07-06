package orderdataindex64

import (
	"bytes"
	"fmt"
)

type IdsFile struct {
	path       string
	idsctt     []byte
	idlen      int
	nextcurpos int
	prevcurpos int
}

func NewIdsFile(path string, idsctt []byte, idlen int) *IdsFile {
	idsf := &IdsFile{path: path, idsctt: idsctt, prevcurpos: len(idsctt), idlen: idlen}
	return idsf
}

func (idf *IdsFile) OldNextKey(curkeybt []byte) []byte {
	//fmt.Println("idsfile curkeybt:", idf.path, idf.nextcurpos, idf.idlen, len(idf.idsctt), idf.idsctt, curkeybt)
	for i := idf.nextcurpos; i < len(idf.idsctt); i += idf.idlen {
		if bytes.Compare(idf.idsctt[i:i+idf.idlen], curkeybt) > 0 {
			bs := idf.idsctt[i : i+idf.idlen]
			idf.nextcurpos += idf.idlen
			fmt.Println("QuickNextKey", bs, i, curkeybt, idf.idlen, idf.nextcurpos, idf.idsctt)
			return bs
		}
	}
	fmt.Println("QuickNextKey", nil, -1, curkeybt, idf.idlen, idf.nextcurpos, idf.idsctt)
	return nil
}

func (idf *IdsFile) OldPreviousKey(prevkeybt []byte) []byte {
	//fmt.Println("idsfile PreviousKey:", idf.path, idf.prevcurpos, idf.idlen, len(idf.idsctt), idf.idsctt, prevkeybt)
	for i := idf.prevcurpos; i-idf.idlen >= 0; i -= idf.idlen {
		if bytes.Compare(idf.idsctt[i-idf.idlen:i], prevkeybt) < 0 {
			bs := idf.idsctt[i-idf.idlen : i]
			fmt.Println("QuickPreviousKey", bs, i, prevkeybt, idf.idlen, idf.prevcurpos, idf.idsctt)
			idf.prevcurpos -= idf.idlen
			return bs
		}
	}
	fmt.Println("QuickPreviousKey", nil, -1, prevkeybt, idf.idlen, idf.prevcurpos, idf.idsctt)
	return nil
}

func (idf *IdsFile) QuickNextKey(curkeybt []byte) []byte {
	nextkey, curp := BytesQuickNextFindAsc(idf.idsctt[idf.nextcurpos:], idf.idlen, curkeybt, 0, len(idf.idsctt[idf.nextcurpos:]))
	//fmt.Println("QuickNextKey", nextkey, curp, curkeybt, idf.idlen, idf.nextcurpos, idf.idsctt)
	idf.nextcurpos += curp
	return nextkey
}

func (idf *IdsFile) QuickPreviousKey(prevkeybt []byte) []byte {
	prevkey, curp := BytesQuickPrevFindAsc(idf.idsctt[:idf.prevcurpos], idf.idlen, prevkeybt, 0, len(idf.idsctt[:idf.prevcurpos]))
	//fmt.Println("QuickPreviousKey", prevkey, curp, prevkeybt, idf.idlen, idf.prevcurpos, idf.idsctt)
	if curp != -1 {
		idf.prevcurpos = curp
	} else {
		idf.prevcurpos = 0
	}
	return prevkey
}

func BytesQuickNextFindAsc(arr []byte, idlen int, tarkey []byte, start, end int) (retbs []byte, curp int) {
	if start < end {
		midp := (start + end) / 2
		if midp%idlen != 0 {
			midp -= midp % idlen
		}
		key := arr[midp : midp+idlen]
		if bytes.Compare(tarkey, key) < 0 {
			if start == midp {
				return key, midp
			} else {
				return BytesQuickNextFindAsc(arr, idlen, tarkey, start, midp)
			}
		} else if bytes.Compare(tarkey, key) > 0 {
			if midp == start {
				if end+idlen <= len(arr) {
					return arr[end : end+idlen], end
				} else {
					return nil, -1
				}
			} else {
				return BytesQuickNextFindAsc(arr, idlen, tarkey, midp, end)
			}
		} else {
			if midp+2*idlen <= len(arr) {
				return arr[midp+idlen : midp+2*idlen], midp + idlen
			} else {
				return nil, -1
			}
		}
	}
	return nil, -1
}

func BytesQuickPrevFindAsc(arr []byte, idlen int, tarkey []byte, start, end int) (retbs []byte, curp int) {
	if start < end {
		midp := (start + end) / 2
		if midp%idlen != 0 {
			midp -= midp % idlen
		}
		key := arr[midp : midp+idlen]
		if bytes.Compare(key, tarkey) < 0 {
			if midp == start {
				return key, midp
			} else {
				return BytesQuickPrevFindAsc(arr, idlen, tarkey, midp, end)
			}
		} else if bytes.Compare(key, tarkey) > 0 {
			if start == midp {
				if start-idlen >= 0 {
					return arr[start-idlen : start], start
				} else {
					return nil, -1
				}
			} else {
				return BytesQuickPrevFindAsc(arr, idlen, tarkey, start, midp)
			}
		} else {
			if midp-idlen >= 0 {
				return arr[midp-idlen : midp], midp - idlen
			} else {
				return nil, -1
			}
		}
	}
	return nil, -1
}

func BytesQuickFindEqualAsc(arr []byte, idlen int, tarkey []byte, start, end int) (curp int) {
	if start < end {
		midp := (start + end) / 2
		if midp%idlen != 0 {
			midp -= midp % idlen
		}
		key := arr[midp : midp+idlen]
		if bytes.Compare(tarkey, key) < 0 {
			if start == midp {
				return -1
			} else {
				return BytesQuickFindEqualAsc(arr, idlen, tarkey, start, midp)
			}
		} else if bytes.Compare(tarkey, key) > 0 {
			if midp == start {
				return -1
			} else {
				return BytesQuickFindEqualAsc(arr, idlen, tarkey, midp, end)
			}
		} else {
			return midp
		}
	}
	return -1
}

func (idf *IdsFile) Reset() {
	idf.nextcurpos = 0
	idf.prevcurpos = len(idf.idsctt)
}

func (idf *IdsFile) Close() {
	idf.idsctt = nil
	idf.nextcurpos = -1
	idf.prevcurpos = -1
}
