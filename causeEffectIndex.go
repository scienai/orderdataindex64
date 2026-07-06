package orderdataindex64

type CauseEffectIndex struct {
	path string
	cau  *OrderIndex
	eff  *OrderIndex
}

func OpenCauseEffectIndex(path string) (c *CauseEffectIndex, e error) {
	c = &CauseEffectIndex{path: path}
	c.cau, _ = OpenOrderIndex(path+"/cause/", DefaultOption())
	c.eff, _ = OpenOrderIndex(path+"/effect/", DefaultOption())
	return c, nil
}

//causeid and  effectid have same objectid in hight bit.
func (c *CauseEffectIndex) SetSentence(causeid uint64, cause []string, effectid uint64, effect []string) error {
	c.cau.SetList(causeid, cause)
	c.eff.SetList(effectid, effect)
	return nil
}

func (c *CauseEffectIndex) UnsetSentence(causeid uint64, cause []string, effectid uint64, effect []string) error {
	c.cau.DeleteList(causeid, cause)
	c.eff.DeleteList(effectid, effect)
	return nil
}

//Query(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator
func (c *CauseEffectIndex) CauseQuery(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	return c.cau.Query(namesls, objectbitsize, newtoold, losecnt)
}

func (c *CauseEffectIndex) EffectQuery(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	return c.eff.Query(namesls, objectbitsize, newtoold, losecnt)
}

func (c *CauseEffectIndex) Close() error {
	c.cau.Close()
	c.eff.Close()
	return nil
}
