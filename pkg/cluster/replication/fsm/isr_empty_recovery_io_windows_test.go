package fsm

import (
	"unsafe"

	"golang.org/x/sys/windows"
)

type consumerRecoveryMemoryCounters struct {
	Size, PageFaults               uint32
	PeakWorkingSet, WorkingSet     uintptr
	PeakPagedPool, PagedPool       uintptr
	PeakNonPagedPool, NonPagedPool uintptr
	Pagefile, PeakPagefile         uintptr
}

var consumerRecoveryGetProcessMemoryInfo = windows.NewLazySystemDLL("psapi.dll").NewProc("GetProcessMemoryInfo")

func sampleConsumerRecoveryProcess() consumerRecoveryProcessSample {
	var io windows.IO_COUNTERS
	// #nosec G103 -- fixed-size native process counter structure for the test process itself.
	if err := windows.NtQueryInformationProcess(windows.CurrentProcess(), windows.ProcessIoCounters, unsafe.Pointer(&io), uint32(unsafe.Sizeof(io)), nil); err != nil {
		return consumerRecoveryProcessSample{}
	}
	result := consumerRecoveryProcessSample{Kind: "windows_process_transfer", Read: io.ReadTransferCount, Write: io.WriteTransferCount}
	var memory consumerRecoveryMemoryCounters
	memory.Size = uint32(unsafe.Sizeof(memory))
	// #nosec G103 -- documented fixed-size PROCESS_MEMORY_COUNTERS structure.
	if ok, _, _ := consumerRecoveryGetProcessMemoryInfo.Call(uintptr(windows.CurrentProcess()), uintptr(unsafe.Pointer(&memory)), uintptr(memory.Size)); ok != 0 {
		result.RSS = uint64(memory.WorkingSet)
	}
	return result
}
