package orderdataindex64

type CausalIndex struct {
	path string
	cau  *OrderIndex
	eff  *OrderIndex
}

func OpenCausalIndex(path string) (c *CausalIndex, e error) {
	c = &CausalIndex{path: path}
	c.cau, _ = OpenOrderIndex(path+"/cau/", DefaultOption())
	c.eff, _ = OpenOrderIndex(path+"/eff/", DefaultOption())
	return c, nil
}

//causeid and  effectid have same objectid in hight bit.
func (c *CausalIndex) SetSentence(causeid uint64, cause []string, effectid uint64, effect []string) error {
	c.cau.SetList(causeid, cause)
	c.eff.SetList(effectid, effect)
	return nil
}

func (c *CausalIndex) UnsetSentence(causeid uint64, cause []string, effectid uint64, effect []string) error {
	c.cau.DeleteList(causeid, cause)
	c.eff.DeleteList(effectid, effect)
	return nil
}

//Query(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator
func (c *CausalIndex) CauseQuery(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	return c.cau.Query(namesls, objectbitsize, newtoold, losecnt)
}

func (c *CausalIndex) EffectQuery(namesls [][]string, objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	return c.eff.Query(namesls, objectbitsize, newtoold, losecnt)
}

func (c *CausalIndex) Close() error {
	c.cau.Close()
	c.eff.Close()
	return nil
}
