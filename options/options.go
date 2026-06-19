package options

type Options struct{
	Addr string
	EvictionLoopInterval int
	MaxKeysAmount int
	InitialSize uint32
	AOFpath string
}

func NewOptions() *Options{
	return &Options{
		Addr: "string",
		EvictionLoopInterval: 5,
		MaxKeysAmount: 200,
		InitialSize: 50,
		AOFpath: ".aof",
	}
}