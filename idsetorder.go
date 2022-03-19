// idorder project memdborder.go
package orderdataindex64

import (
	"bytespool"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"

	"github.com/epowsal/orderdata"
	"github.com/epowsal/orderthumb"
	"github.com/epowsal/toolfunc"
)

type NameValIndex struct {
	odb        *OrderIndex
	namels     []string
	condls     []string
	valuels    []string
	curvaluels [][]byte
	namedbls   []interface{}
	valuedbls  []interface{}
	vallsindex []int
	vallscount []int
}

func (nvi *NameValIndex) Next() bool {
	if nvi.vallsindex[len(nvi.vallsindex)-1]+1 < nvi.vallscount[len(nvi.vallscount)-1] {
		nvi.vallsindex[len(nvi.vallsindex)-1] += 1

		val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-1], nvi.condls[len(nvi.vallsindex)-1], nvi.valuels[len(nvi.vallsindex)-1], nvi.curvaluels[len(nvi.vallsindex)-1], false)
		var valuedb interface{}
		if validsm != nil {
			valuedb = validsm
		} else {
			valuedb = validsf
		}
		nvi.valuedbls[len(nvi.vallsindex)-1] = valuedb
		nvi.curvaluels[len(nvi.vallsindex)-1] = val
		if false {
			fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
		}
		return true
	} else if len(nvi.vallsindex)-2 >= 0 {
		if nvi.vallsindex[len(nvi.vallsindex)-2]+1 < nvi.vallscount[len(nvi.vallscount)-2] {
			nvi.vallsindex[len(nvi.vallsindex)-2] += 1
			nvi.vallsindex[len(nvi.vallsindex)-1] = 0

			val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-2], nvi.condls[len(nvi.vallsindex)-2], nvi.valuels[len(nvi.vallsindex)-2], nvi.curvaluels[len(nvi.vallsindex)-2], false)
			var valuedb interface{}
			if validsm != nil {
				valuedb = validsm
			} else {
				valuedb = validsf
			}
			nvi.valuedbls[len(nvi.vallsindex)-2] = valuedb
			nvi.curvaluels[len(nvi.vallsindex)-2] = val
			if false {
				fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
			}
			for i := 1; i > 0; i-- {
				val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
				var valuedb interface{}
				if validsm != nil {
					valuedb = validsm
				} else {
					valuedb = validsf
				}
				nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
				nvi.curvaluels[len(nvi.vallsindex)-i] = val
			}
			return true
		} else if len(nvi.vallsindex)-3 >= 0 {
			if nvi.vallsindex[len(nvi.vallsindex)-3]+1 < nvi.vallscount[len(nvi.vallscount)-3] {
				nvi.vallsindex[len(nvi.vallsindex)-3] += 1
				nvi.vallsindex[len(nvi.vallsindex)-1] = 0
				nvi.vallsindex[len(nvi.vallsindex)-2] = 0

				val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-3], nvi.condls[len(nvi.vallsindex)-3], nvi.valuels[len(nvi.vallsindex)-3], nvi.curvaluels[len(nvi.vallsindex)-3], false)
				var valuedb interface{}
				if validsm != nil {
					valuedb = validsm
				} else {
					valuedb = validsf
				}
				nvi.valuedbls[len(nvi.vallsindex)-3] = valuedb
				nvi.curvaluels[len(nvi.vallsindex)-3] = val
				if false {
					fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
				}
				for i := 2; i > 0; i-- {
					val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
					var valuedb interface{}
					if validsm != nil {
						valuedb = validsm
					} else {
						valuedb = validsf
					}
					nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
					nvi.curvaluels[len(nvi.vallsindex)-i] = val
				}
				return true
			} else if len(nvi.vallsindex)-4 >= 0 {
				if nvi.vallsindex[len(nvi.vallsindex)-4]+1 < nvi.vallscount[len(nvi.vallscount)-4] {
					nvi.vallsindex[len(nvi.vallsindex)-4] += 1
					nvi.vallsindex[len(nvi.vallsindex)-1] = 0
					nvi.vallsindex[len(nvi.vallsindex)-2] = 0
					nvi.vallsindex[len(nvi.vallsindex)-3] = 0

					val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-4], nvi.condls[len(nvi.vallsindex)-4], nvi.valuels[len(nvi.vallsindex)-4], nvi.curvaluels[len(nvi.vallsindex)-4], false)
					var valuedb interface{}
					if validsm != nil {
						valuedb = validsm
					} else {
						valuedb = validsf
					}
					nvi.valuedbls[len(nvi.vallsindex)-4] = valuedb
					nvi.curvaluels[len(nvi.vallsindex)-4] = val
					if false {
						fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
					}
					for i := 3; i > 0; i-- {
						val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
						var valuedb interface{}
						if validsm != nil {
							valuedb = validsm
						} else {
							valuedb = validsf
						}
						nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
						nvi.curvaluels[len(nvi.vallsindex)-i] = val
					}
					return true
				} else if len(nvi.vallsindex)-5 >= 0 {
					if nvi.vallsindex[len(nvi.vallsindex)-5]+1 < nvi.vallscount[len(nvi.vallscount)-5] {
						nvi.vallsindex[len(nvi.vallsindex)-5] += 1
						nvi.vallsindex[len(nvi.vallsindex)-1] = 0
						nvi.vallsindex[len(nvi.vallsindex)-2] = 0
						nvi.vallsindex[len(nvi.vallsindex)-3] = 0
						nvi.vallsindex[len(nvi.vallsindex)-4] = 0

						val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-5], nvi.condls[len(nvi.vallsindex)-5], nvi.valuels[len(nvi.vallsindex)-5], nvi.curvaluels[len(nvi.vallsindex)-5], false)
						var valuedb interface{}
						if validsm != nil {
							valuedb = validsm
						} else {
							valuedb = validsf
						}
						nvi.valuedbls[len(nvi.vallsindex)-5] = valuedb
						nvi.curvaluels[len(nvi.vallsindex)-6] = val
						if false {
							fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
						}
						for i := 4; i > 0; i-- {
							val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
							var valuedb interface{}
							if validsm != nil {
								valuedb = validsm
							} else {
								valuedb = validsf
							}
							nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
							nvi.curvaluels[len(nvi.vallsindex)-i] = val
						}
						return true
					} else if len(nvi.vallsindex)-6 >= 0 {
						if nvi.vallsindex[len(nvi.vallsindex)-6]+1 < nvi.vallscount[len(nvi.vallscount)-6] {
							nvi.vallsindex[len(nvi.vallsindex)-6] += 1
							nvi.vallsindex[len(nvi.vallsindex)-1] = 0
							nvi.vallsindex[len(nvi.vallsindex)-2] = 0
							nvi.vallsindex[len(nvi.vallsindex)-3] = 0
							nvi.vallsindex[len(nvi.vallsindex)-4] = 0
							nvi.vallsindex[len(nvi.vallsindex)-5] = 0

							val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-6], nvi.condls[len(nvi.vallsindex)-6], nvi.valuels[len(nvi.vallsindex)-6], nvi.curvaluels[len(nvi.vallsindex)-6], false)
							var valuedb interface{}
							if validsm != nil {
								valuedb = validsm
							} else {
								valuedb = validsf
							}
							nvi.valuedbls[len(nvi.vallsindex)-6] = valuedb
							nvi.curvaluels[len(nvi.vallsindex)-6] = val
							if false {
								fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
							}
							for i := 5; i > 0; i-- {
								val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
								var valuedb interface{}
								if validsm != nil {
									valuedb = validsm
								} else {
									valuedb = validsf
								}
								nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
								nvi.curvaluels[len(nvi.vallsindex)-i] = val
							}
							return true
						} else if len(nvi.vallsindex)-7 >= 0 {
							if nvi.vallsindex[len(nvi.vallsindex)-7]+1 < nvi.vallscount[len(nvi.vallscount)-7] {
								nvi.vallsindex[len(nvi.vallsindex)-7] += 1
								nvi.vallsindex[len(nvi.vallsindex)-1] = 0
								nvi.vallsindex[len(nvi.vallsindex)-2] = 0
								nvi.vallsindex[len(nvi.vallsindex)-3] = 0
								nvi.vallsindex[len(nvi.vallsindex)-4] = 0
								nvi.vallsindex[len(nvi.vallsindex)-5] = 0
								nvi.vallsindex[len(nvi.vallsindex)-6] = 0

								val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-7], nvi.condls[len(nvi.vallsindex)-7], nvi.valuels[len(nvi.vallsindex)-7], nvi.curvaluels[len(nvi.vallsindex)-7], false)
								var valuedb interface{}
								if validsm != nil {
									valuedb = validsm
								} else {
									valuedb = validsf
								}
								nvi.valuedbls[len(nvi.vallsindex)-7] = valuedb
								nvi.curvaluels[len(nvi.vallsindex)-7] = val
								if false {
									fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
								}
								for i := 6; i > 0; i-- {
									val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
									var valuedb interface{}
									if validsm != nil {
										valuedb = validsm
									} else {
										valuedb = validsf
									}
									nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
									nvi.curvaluels[len(nvi.vallsindex)-i] = val
								}
								return true
							} else if len(nvi.vallsindex)-8 >= 0 {
								if nvi.vallsindex[len(nvi.vallsindex)-8]+1 < nvi.vallscount[len(nvi.vallscount)-8] {
									nvi.vallsindex[len(nvi.vallsindex)-8] += 1
									nvi.vallsindex[len(nvi.vallsindex)-1] = 0
									nvi.vallsindex[len(nvi.vallsindex)-2] = 0
									nvi.vallsindex[len(nvi.vallsindex)-3] = 0
									nvi.vallsindex[len(nvi.vallsindex)-4] = 0
									nvi.vallsindex[len(nvi.vallsindex)-5] = 0
									nvi.vallsindex[len(nvi.vallsindex)-6] = 0
									nvi.vallsindex[len(nvi.vallsindex)-7] = 0

									val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-8], nvi.condls[len(nvi.vallsindex)-8], nvi.valuels[len(nvi.vallsindex)-8], nvi.curvaluels[len(nvi.vallsindex)-8], false)
									var valuedb interface{}
									if validsm != nil {
										valuedb = validsm
									} else {
										valuedb = validsf
									}
									nvi.valuedbls[len(nvi.vallsindex)-8] = valuedb
									nvi.curvaluels[len(nvi.vallsindex)-8] = val
									if false {
										fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
									}
									for i := 7; i > 0; i-- {
										val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
										var valuedb interface{}
										if validsm != nil {
											valuedb = validsm
										} else {
											valuedb = validsf
										}
										nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
										nvi.curvaluels[len(nvi.vallsindex)-i] = val
									}
									return true
								} else if len(nvi.vallsindex)-9 >= 0 {
									if nvi.vallsindex[len(nvi.vallsindex)-9]+1 < nvi.vallscount[len(nvi.vallscount)-9] {
										nvi.vallsindex[len(nvi.vallsindex)-9] += 1
										nvi.vallsindex[len(nvi.vallsindex)-1] = 0
										nvi.vallsindex[len(nvi.vallsindex)-2] = 0
										nvi.vallsindex[len(nvi.vallsindex)-3] = 0
										nvi.vallsindex[len(nvi.vallsindex)-4] = 0
										nvi.vallsindex[len(nvi.vallsindex)-5] = 0
										nvi.vallsindex[len(nvi.vallsindex)-6] = 0
										nvi.vallsindex[len(nvi.vallsindex)-7] = 0
										nvi.vallsindex[len(nvi.vallsindex)-8] = 0

										val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-9], nvi.condls[len(nvi.vallsindex)-9], nvi.valuels[len(nvi.vallsindex)-9], nvi.curvaluels[len(nvi.vallsindex)-9], false)
										var valuedb interface{}
										if validsm != nil {
											valuedb = validsm
										} else {
											valuedb = validsf
										}
										nvi.valuedbls[len(nvi.vallsindex)-9] = valuedb
										nvi.curvaluels[len(nvi.vallsindex)-9] = val
										if false {
											fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
										}
										for i := 8; i > 0; i-- {
											val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
											var valuedb interface{}
											if validsm != nil {
												valuedb = validsm
											} else {
												valuedb = validsf
											}
											nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
											nvi.curvaluels[len(nvi.vallsindex)-i] = val
										}
										return true
									} else if len(nvi.vallsindex)-10 >= 0 {
										if nvi.vallsindex[len(nvi.vallsindex)-10]+1 < nvi.vallscount[len(nvi.vallscount)-10] {
											nvi.vallsindex[len(nvi.vallsindex)-10] += 1
											nvi.vallsindex[len(nvi.vallsindex)-1] = 0
											nvi.vallsindex[len(nvi.vallsindex)-2] = 0
											nvi.vallsindex[len(nvi.vallsindex)-3] = 0
											nvi.vallsindex[len(nvi.vallsindex)-4] = 0
											nvi.vallsindex[len(nvi.vallsindex)-5] = 0
											nvi.vallsindex[len(nvi.vallsindex)-6] = 0
											nvi.vallsindex[len(nvi.vallsindex)-7] = 0
											nvi.vallsindex[len(nvi.vallsindex)-8] = 0
											nvi.vallsindex[len(nvi.vallsindex)-9] = 0

											val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-10], nvi.condls[len(nvi.vallsindex)-10], nvi.valuels[len(nvi.vallsindex)-10], nvi.curvaluels[len(nvi.vallsindex)-10], false)
											var valuedb interface{}
											if validsm != nil {
												valuedb = validsm
											} else {
												valuedb = validsf
											}
											nvi.valuedbls[len(nvi.vallsindex)-10] = valuedb
											nvi.curvaluels[len(nvi.vallsindex)-10] = val
											if false {
												fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
											}
											for i := 9; i > 0; i-- {
												val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
												var valuedb interface{}
												if validsm != nil {
													valuedb = validsm
												} else {
													valuedb = validsf
												}
												nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
												nvi.curvaluels[len(nvi.vallsindex)-i] = val
											}
											return true
										} else if len(nvi.vallsindex)-11 >= 0 {
											if nvi.vallsindex[len(nvi.vallsindex)-11]+1 < nvi.vallscount[len(nvi.vallscount)-11] {
												nvi.vallsindex[len(nvi.vallsindex)-11] += 1

												val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-11], nvi.condls[len(nvi.vallsindex)-11], nvi.valuels[len(nvi.vallsindex)-11], nvi.curvaluels[len(nvi.vallsindex)-11], false)
												var valuedb interface{}
												if validsm != nil {
													valuedb = validsm
												} else {
													valuedb = validsf
												}
												nvi.valuedbls[len(nvi.vallsindex)-11] = valuedb
												nvi.curvaluels[len(nvi.vallsindex)-11] = val
												if false {
													fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
												}
												for i := 10; i > 0; i-- {
													val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
													var valuedb interface{}
													if validsm != nil {
														valuedb = validsm
													} else {
														valuedb = validsf
													}
													nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
													nvi.curvaluels[len(nvi.vallsindex)-i] = val
													nvi.vallsindex[len(nvi.vallsindex)-i] = 0
												}
												return true
											} else if len(nvi.vallsindex)-12 >= 0 {
												if nvi.vallsindex[len(nvi.vallsindex)-12]+1 < nvi.vallscount[len(nvi.vallscount)-12] {
													nvi.vallsindex[len(nvi.vallsindex)-12] += 1

													val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-12], nvi.condls[len(nvi.vallsindex)-12], nvi.valuels[len(nvi.vallsindex)-12], nvi.curvaluels[len(nvi.vallsindex)-12], false)
													var valuedb interface{}
													if validsm != nil {
														valuedb = validsm
													} else {
														valuedb = validsf
													}
													nvi.valuedbls[len(nvi.vallsindex)-12] = valuedb
													nvi.curvaluels[len(nvi.vallsindex)-12] = val
													if false {
														fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
													}
													for i := 11; i > 0; i-- {
														val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
														var valuedb interface{}
														if validsm != nil {
															valuedb = validsm
														} else {
															valuedb = validsf
														}
														nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
														nvi.curvaluels[len(nvi.vallsindex)-i] = val
														nvi.vallsindex[len(nvi.vallsindex)-i] = 0
													}
													return true
												} else if len(nvi.vallsindex)-13 >= 0 {
													if nvi.vallsindex[len(nvi.vallsindex)-13]+1 < nvi.vallscount[len(nvi.vallscount)-13] {
														nvi.vallsindex[len(nvi.vallsindex)-13] += 1

														val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-13], nvi.condls[len(nvi.vallsindex)-13], nvi.valuels[len(nvi.vallsindex)-13], nvi.curvaluels[len(nvi.vallsindex)-13], false)
														var valuedb interface{}
														if validsm != nil {
															valuedb = validsm
														} else {
															valuedb = validsf
														}
														nvi.valuedbls[len(nvi.vallsindex)-13] = valuedb
														nvi.curvaluels[len(nvi.vallsindex)-13] = val
														if false {
															fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
														}
														for i := 12; i > 0; i-- {
															val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
															var valuedb interface{}
															if validsm != nil {
																valuedb = validsm
															} else {
																valuedb = validsf
															}
															nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
															nvi.curvaluels[len(nvi.vallsindex)-i] = val
															nvi.vallsindex[len(nvi.vallsindex)-i] = 0
														}
														return true
													} else if len(nvi.vallsindex)-14 >= 0 {
														if nvi.vallsindex[len(nvi.vallsindex)-14]+1 < nvi.vallscount[len(nvi.vallscount)-14] {
															nvi.vallsindex[len(nvi.vallsindex)-14] += 1

															val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-14], nvi.condls[len(nvi.vallsindex)-14], nvi.valuels[len(nvi.vallsindex)-14], nvi.curvaluels[len(nvi.vallsindex)-14], false)
															var valuedb interface{}
															if validsm != nil {
																valuedb = validsm
															} else {
																valuedb = validsf
															}
															nvi.valuedbls[len(nvi.vallsindex)-14] = valuedb
															nvi.curvaluels[len(nvi.vallsindex)-14] = val
															if false {
																fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
															}
															for i := 13; i > 0; i-- {
																val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
																var valuedb interface{}
																if validsm != nil {
																	valuedb = validsm
																} else {
																	valuedb = validsf
																}
																nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
																nvi.curvaluels[len(nvi.vallsindex)-i] = val
																nvi.vallsindex[len(nvi.vallsindex)-i] = 0
															}
															return true
														} else if len(nvi.vallsindex)-15 >= 0 {
															if nvi.vallsindex[len(nvi.vallsindex)-15]+1 < nvi.vallscount[len(nvi.vallscount)-15] {
																nvi.vallsindex[len(nvi.vallsindex)-15] += 1

																val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-15], nvi.condls[len(nvi.vallsindex)-15], nvi.valuels[len(nvi.vallsindex)-15], nvi.curvaluels[len(nvi.vallsindex)-15], false)
																var valuedb interface{}
																if validsm != nil {
																	valuedb = validsm
																} else {
																	valuedb = validsf
																}
																nvi.valuedbls[len(nvi.vallsindex)-15] = valuedb
																nvi.curvaluels[len(nvi.vallsindex)-15] = val
																if false {
																	fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
																}
																for i := 14; i > 0; i-- {
																	val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
																	var valuedb interface{}
																	if validsm != nil {
																		valuedb = validsm
																	} else {
																		valuedb = validsf
																	}
																	nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
																	nvi.curvaluels[len(nvi.vallsindex)-i] = val
																	nvi.vallsindex[len(nvi.vallsindex)-i] = 0
																}
																return true
															} else if len(nvi.vallsindex)-16 >= 0 {
																if nvi.vallsindex[len(nvi.vallsindex)-16]+1 < nvi.vallscount[len(nvi.vallscount)-16] {
																	nvi.vallsindex[len(nvi.vallsindex)-16] += 1

																	val, valcount, nameidsm, nameidsf, validsm, validsf := nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-16], nvi.condls[len(nvi.vallsindex)-16], nvi.valuels[len(nvi.vallsindex)-16], nvi.curvaluels[len(nvi.vallsindex)-16], false)
																	var valuedb interface{}
																	if validsm != nil {
																		valuedb = validsm
																	} else {
																		valuedb = validsf
																	}
																	nvi.valuedbls[len(nvi.vallsindex)-16] = valuedb
																	nvi.curvaluels[len(nvi.vallsindex)-16] = val
																	if false {
																		fmt.Println(val, valcount, nameidsm, nameidsf, validsm, validsf)
																	}
																	for i := 15; i > 0; i-- {
																		val, valcount, nameidsm, nameidsf, validsm, validsf = nvi.odb.valsIndexLoad(nvi.namels[len(nvi.vallsindex)-i], nvi.condls[len(nvi.vallsindex)-i], nvi.valuels[len(nvi.vallsindex)-i], nil, false)
																		var valuedb interface{}
																		if validsm != nil {
																			valuedb = validsm
																		} else {
																			valuedb = validsf
																		}
																		nvi.valuedbls[len(nvi.vallsindex)-i] = valuedb
																		nvi.curvaluels[len(nvi.vallsindex)-i] = val
																		nvi.vallsindex[len(nvi.vallsindex)-i] = 0
																	}
																	return true
																} else {
																	return false
																}
															}
														}
													}
												}
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	return false
}

type Iterator struct {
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
}

func NewIterator(newtoold bool, odb *OrderIndex, names []string) *Iterator {
	ido := &Iterator{newtoold: newtoold, odb: odb, names: names}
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
func (ido *Iterator) SetSeekFrom(fromid uint64) bool {
	ido.seekfromid = fromid
	return true
}

func (ido *Iterator) addContainEqualIndex(indexname string) bool {
	memdb, ofdb := ido.odb.idsIndexLoad(indexname)
	ido.ind_name.Store(len(ido.containindexlist), indexname)
	if ofdb != nil {
		ido.containindexlist = append(ido.containindexlist, ofdb)
	} else {
		ido.containindexlist = append(ido.containindexlist, memdb)
	}
	return true
}

func (ido *Iterator) addValueContainIndex(odb *OrderIndex, valnamels []string) bool {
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

func (ido *Iterator) addExcludeEqualIndex(indexname string) bool {
	memdb, ofdb := ido.odb.idsIndexLoad(indexname)
	if ofdb != nil {
		ido.excludeindexlist = append(ido.excludeindexlist, ofdb)
	} else {
		ido.excludeindexlist = append(ido.excludeindexlist, memdb)
	}
	return true
}

func (ido *Iterator) indexReset(indexdb interface{}) bool {
	switch indexdb.(type) {
	case *orderdata.OrderData:
	case *orderthumb.OrderData:
	case *NameValIndex:
	}
	return true
}

func (ido *Iterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := ido.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func any(bls []bool, b, c bool) bool {
	for i := 0; i < len(bls); i++ {
		if bls[i] == b {
			return c
		}
	}
	return !c
}

func (ido *Iterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *orderdata.OrderData:
		ofdb := indexdb.(*orderdata.OrderData)
		curkeybt := make([]byte, 8)
		binary.BigEndian.PutUint64(curkeybt, curkey)
		nextbuf := bytespool.Get(8)
		defer bytespool.Put(nextbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nextbuf)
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
		nextbuf := bytespool.Get(8)
		defer bytespool.Put(nextbuf)
		indexfdbcuridbt2, bnextok := ofdb.NextKey(curkeybt, nextbuf)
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
		nextbuf := bytespool.Get(8)
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) > binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nextbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nextbuf)
				}
			default:
				p(namevalindex.namedbls[i])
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
			var valnextbs []byte
			var valnextb error = errors.New("error")
			switch namevalindex.valuedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.valuedbls[i].(*orderthumb.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderthumb.OrderData).NextKey(curkeybt, nextbuf)
				}
			case *orderdata.OrderData:
				if namevalindex.valuedbls[i].(*orderdata.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderdata.OrderData).NextKey(curkeybt, nextbuf)
				}
			default:
				p(namevalindex.namedbls[i])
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
		bytespool.Put(nextbuf)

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

func (ido *Iterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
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
		prebuf := bytespool.Get(8)
		defer bytespool.Put(prebuf)
		for i := 0; i < len(namevalindex.namedbls) && zerokeycnt <= ido.allowlosecount; i++ {
			lastkey, bllk := ido.containindexlastkey.Load(namevalindex.namedbls[i])
			if bllk && lastkey.(uint64) > 0 && lastkey.(uint64) < binary.BigEndian.Uint64(curkeybt) {
				lastkeybt := make([]byte, 8)
				binary.BigEndian.PutUint64(lastkeybt, lastkey.(uint64))
				namebsls = append(namebsls, lastkeybt)
				namebls = append(namebls, nil)
				continue
			}
			var namenextbs []byte
			var namenextb error = errors.New("error")
			switch namevalindex.namedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.namedbls[i].(*orderthumb.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, prebuf)
				}
			case *orderdata.OrderData:
				if namevalindex.namedbls[i].(*orderdata.OrderData) != nil {
					namenextbs, namenextb = namevalindex.namedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, prebuf)
				}
			default:
				p(namevalindex.namedbls[i])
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
			var valnextbs []byte
			var valnextb error = errors.New("error")
			switch namevalindex.valuedbls[i].(type) {
			case *orderthumb.OrderData:
				if namevalindex.valuedbls[i].(*orderthumb.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderthumb.OrderData).PreviousKey(curkeybt, prebuf)
				}
			case *orderdata.OrderData:
				if namevalindex.valuedbls[i].(*orderdata.OrderData) != nil {
					valnextbs, valnextb = namevalindex.valuedbls[i].(*orderdata.OrderData).PreviousKey(curkeybt, prebuf)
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

func (ido *Iterator) Seek(key uint64) bool {
	for _, exinddb := range ido.excludeindexlist {
		ido.indexReset(exinddb)
		fndidcnt := ido.indexNextId(exinddb, key-1, 0)
		if havezerokey(fndidcnt) == false && len(fndidcnt) == 1 {
			return true
		}
	}
	return false
}

func IntIndex(valls []int, val int) int {
	for i := 0; i < len(valls); i++ {
		if valls[i] == val {
			return i
		}
	}
	return -1
}

func (ido *Iterator) Reset() bool {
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

func (ido *Iterator) SetAllowLoseCount(losecnt int) bool {
	ido.allowlosecount = losecnt
	return true
}

func havezerokey(fndidcnt map[uint64]int) bool {
	for key, _ := range fndidcnt {
		if key == 0 {
			return true
		}
	}
	return false
}

func nonezeromaxcnt(fndidcnt map[uint64]int) (minkey, maxkey, maxcntkey uint64, maxcnt, othercnt, zerocnt int) {
	minkey = ^uint64(0)
	for key, cnt := range fndidcnt {
		if key == 0 {
			zerocnt += cnt
			othercnt += cnt
			continue
		}
		if key < minkey {
			minkey = key
		}
		if key > maxkey {
			maxkey = key
		}
		if cnt > maxcnt {
			if maxcnt > 0 {
				othercnt += maxcnt
			}
			maxcntkey = key
			maxcnt = cnt
		} else {
			othercnt += cnt
		}
	}
	return minkey, maxkey, maxcntkey, maxcnt, othercnt, zerocnt
}

func nextlosecntmaxkey(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	if keys[0] == 0 {
		curcnt = fndidcnt[0]
	}
	if curcnt > lostcnt {
		return 0
	}
	for i := len(keys) - 1; i >= 0; i-- {
		if curcnt+fndidcnt[keys[i]] > lostcnt {
			if keys[i] > 0 {
				return keys[i] - 1
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[keys[i]]
		}
	}
	return 0
}

func prevlosecntmaxkey(fndidcnt map[uint64]int, lostcnt int) (losemaxkey uint64) {
	keys := []uint64{}
	for key, _ := range fndidcnt {
		keys = append(keys, key)
	}
	toolfunc.Uint64QuickSortAsc(keys, 0, len(keys)-1)
	curcnt := 0
	for _, id := range keys {
		if curcnt+fndidcnt[id] > lostcnt {
			if id > 0 {
				return id + 1
			} else {
				return 0
			}
		} else {
			curcnt += fndidcnt[id]
		}
	}
	return 0
}

func getzerocnt(fndidcnt map[uint64]int) (cnt int) {
	cnt, bl := fndidcnt[uint64(0)]
	if bl {
		return cnt
	}
	return 0
}

func (ido *Iterator) nextId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		//fmt.Println("nextid start")
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]
			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey > curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := ido.indexNextId(indexdb, curkey, getzerocnt(idcntmap))
			var maxid uint64
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > maxid {
					maxid = fickey
				}
			}
			if getzerocnt(idcntmap) > ido.allowlosecount {
				break
			}
			if ido.allowlosecount == 0 {
				if maxid > 0 && curkey < maxid-1 {
					curkey = maxid - 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				return maxcntkey
			}
		}
		if zerocnt <= ido.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmkey > 0 {
				curkey = losecntmkey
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

func (ido *Iterator) previousId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(ido.containindexlist); ctnindi++ {
			indexdb := ido.containindexlist[ctnindi]

			lastkey := ido.indexLastKey(indexdb)
			if lastkey > 0 && lastkey < curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := ido.indexPreviousId(indexdb, curkey, getzerocnt(idcntmap))
			var minid uint64 = ^uint64(0)
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > 0 && fickey < minid {
					minid = fickey
				}
			}
			if getzerocnt(idcntmap) > ido.allowlosecount {
				break
			}
			if ido.allowlosecount == 0 {
				if curkey > minid+1 {
					curkey = minid + 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("prev idcntmap", ido.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= ido.allowlosecount && ido.allowlosecount == othercnt && maxcnt > 0 {
			if !ido.Seek(maxcntkey) {
				return maxcntkey
			}
		}
		if zerocnt <= ido.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, ido.allowlosecount)
			if losecntmaxkey > 0 {
				curkey = losecntmaxkey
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

func (ido *Iterator) ParentClose() bool {
	ido.Close()
	ido.odb.Close()
	return true
}

func (ido *Iterator) Close() bool {
	for ind, indexname := range ido.names {
		switch ido.containindexlist[ind].(type) {
		case *orderdata.OrderData:
			ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*orderdata.OrderData))
		case *orderthumb.OrderData:
			//ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*orderthumb.OrderData), nil)
			ido.containindexlist[ind].(*orderthumb.OrderData).Close()
		case *NameValIndex:
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).namedbls); i++ {
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderdata.OrderData))
				case *orderthumb.OrderData:
					//ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData), nil)
					ido.containindexlist[ind].(*NameValIndex).namedbls[i].(*orderthumb.OrderData).Close()
				default:
					p(ido.containindexlist[ind].(*NameValIndex).namedbls[i])
					panic("error")
				}
			}
			for i := 0; i < len(ido.containindexlist[ind].(*NameValIndex).valuedbls); i++ {
				switch ido.containindexlist[ind].(*NameValIndex).namedbls[i].(type) {
				case *orderdata.OrderData:
					ido.odb.idsIndexUnload(indexname, nil, ido.containindexlist[ind].(*NameValIndex).valuedbls[i].(*orderdata.OrderData))
				case *orderthumb.OrderData:
					//ido.odb.idsIndexUnload(indexname, ido.containindexlist[ind].(*NameValIndex).valuedbls[i].(*orderthumb.OrderData), nil)
					ido.containindexlist[ind].(*NameValIndex).valuedbls[i].(*orderthumb.OrderData).Close()
				default:
					p(ido.containindexlist[ind].(*NameValIndex).namedbls[i])
					panic("error")
				}
			}
		}
	}
	return true
}

func (ido *Iterator) Next() bool {
	if ido.newtoold == false {
		foundid := ido.nextId(ido.seekfromid)
		if foundid == 0 || ido.seekfromid == foundid {
			return false
		}
		ido.seekfromid = foundid
	} else {
		foundid := ido.previousId(ido.seekfromid)
		if foundid == 0 || ido.seekfromid == foundid {
			return false
		}
		ido.seekfromid = foundid
	}
	return true
}

func (ido *Iterator) GetId() uint64 {
	return ido.seekfromid
}

type ObjectIterator struct {
	idols               []*Iterator
	objectbitsize       int
	seekfromid          uint64
	newtoold            bool
	allowlosecount      int
	containindexlastkey sync.Map
}

func NewObjectIterator(objectbitsize int, newtoold bool, losecnt int) *ObjectIterator {
	oit := &ObjectIterator{objectbitsize: objectbitsize, newtoold: newtoold, allowlosecount: losecnt}
	if newtoold == false {
		oit.seekfromid = 0
	} else {
		oit.seekfromid = ^uint64(0)
	}
	return oit
}
func (oit *ObjectIterator) SetSeekFrom(fromid uint64) bool {
	oit.seekfromid = fromid
	return true
}

func (oit *ObjectIterator) add(ido *Iterator) bool {
	oit.idols = append(oit.idols, ido)
	return true
}

func (oit *ObjectIterator) indexLastKey(indexdb interface{}) uint64 {
	val, bload := oit.containindexlastkey.Load(indexdb)
	if !bload {
		return 0
	}
	return val.(uint64)
}

func (oit *ObjectIterator) indexNextId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *Iterator:
		if indexdb.(*Iterator).Next() {
			nextkey := indexdb.(*Iterator).GetId() >> (64 - oit.objectbitsize)
			oit.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else {
			foundidcnt[0] = 1
			return foundidcnt
		}
	default:
		panic("unsupport iterator")
	}
	foundidcnt[0] = 1
	return foundidcnt
}

func (oit *ObjectIterator) indexPreviousId(indexdb interface{}, curkey uint64, zerokeycnt int) (foundidcnt map[uint64]int) {
	foundidcnt = make(map[uint64]int, 0)
	switch indexdb.(type) {
	case *Iterator:
		if indexdb.(*Iterator).Next() {
			nextkey := indexdb.(*Iterator).GetId() >> (64 - oit.objectbitsize)
			oit.containindexlastkey.Store(indexdb, nextkey)
			foundidcnt[nextkey] = 1
			return foundidcnt
		} else {
			foundidcnt[0] = 1
			return foundidcnt
		}
	default:
		panic("unsupport iterator")
	}
	foundidcnt[0] = 1
	return foundidcnt
}
func (oit *ObjectIterator) Reset() bool {
	for _, ido := range oit.idols {
		ido.Reset()
	}
	return true
}
func (oit *ObjectIterator) nextId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(oit.idols); ctnindi++ {
			indexdb := oit.idols[ctnindi]
			lastkey := oit.indexLastKey(indexdb)
			if lastkey > 0 && lastkey > curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := oit.indexNextId(indexdb, curkey, getzerocnt(idcntmap))
			var maxid uint64
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > maxid {
					maxid = fickey
				}
			}
			if getzerocnt(fndidcnt) > oit.allowlosecount {
				break
			}
			if oit.allowlosecount == 0 {
				if maxid > 0 && curkey < maxid-1 {
					curkey = maxid - 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("nextid end", oit.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= oit.allowlosecount && oit.allowlosecount == othercnt && maxcnt > 0 {
			return maxcntkey
		}
		if zerocnt <= oit.allowlosecount {
			losecntmkey := nextlosecntmaxkey(idcntmap, oit.allowlosecount)
			if losecntmkey > 0 {
				curkey = losecntmkey
				continue
			}
		}

		return 0

	}
	return 0
}

func (oit *ObjectIterator) previousId(curkey uint64) (foundid uint64) {
	for true {
		idcntmap := make(map[uint64]int, 0)
		for ctnindi := 0; ctnindi < len(oit.idols); ctnindi++ {
			indexdb := oit.idols[ctnindi]

			lastkey := oit.indexLastKey(indexdb)
			if lastkey > 0 && lastkey < curkey {
				_, bl := idcntmap[lastkey]
				if bl {
					idcntmap[lastkey] += 1
				} else {
					idcntmap[lastkey] = 1
				}
				continue
			}
			fndidcnt := oit.indexPreviousId(indexdb, curkey, getzerocnt(idcntmap))
			var minid uint64 = ^uint64(0)
			for fickey, ficval := range fndidcnt {
				_, bl := idcntmap[fickey]
				if bl {
					idcntmap[fickey] += ficval
				} else {
					idcntmap[fickey] = ficval
				}
				if fickey > 0 && fickey < minid {
					minid = fickey
				}
			}
			if getzerocnt(fndidcnt) > oit.allowlosecount {
				break
			}
			if oit.allowlosecount == 0 {
				if curkey > minid+1 {
					curkey = minid + 1
				}
			}
		}
		_, _, maxcntkey, maxcnt, othercnt, zerocnt := nonezeromaxcnt(idcntmap)
		//fmt.Println("prev idcntmap", oit.allowlosecount, maxcntkey, maxcnt, othercnt, zerocnt, idcntmap)
		if zerocnt <= oit.allowlosecount && oit.allowlosecount == othercnt && maxcnt > 0 {
			return maxcntkey
		}
		if zerocnt <= oit.allowlosecount {
			losecntmaxkey := prevlosecntmaxkey(idcntmap, oit.allowlosecount)
			if losecntmaxkey > 0 {
				curkey = losecntmaxkey
				continue
			}
		}
		return 0
	}
	return 0
}

func (oit *ObjectIterator) Next() bool {
	if oit.newtoold == false {
		foundid := oit.nextId(oit.seekfromid)
		if foundid == 0 || oit.seekfromid == foundid {
			return false
		}
		oit.seekfromid = foundid
	} else {
		foundid := oit.previousId(oit.seekfromid)
		if foundid == 0 || oit.seekfromid == foundid {
			return false
		}
		oit.seekfromid = foundid
	}
	return true
}

func (oit *ObjectIterator) GetObjectId() uint64 {
	return oit.seekfromid
}

func (oit *ObjectIterator) ParentClose() bool {
	for i, ido := range oit.idols {
		if i < len(oit.idols)-1 {
			ido.Close()
		} else {
			ido.ParentClose()
		}
	}
	return true
}

func (oit *ObjectIterator) Close() bool {
	for _, ido := range oit.idols {
		ido.Close()
	}
	return true
}
