package workmetrics

import "strings"

const nextCatalogSHA256 = "8287e43dc5ae8c117a00c28413ac7158f4de45076cceadfe3517d241c3b57360"

var targetTask = map[string]string{
	"team":     "TEAM",
	"tracking": "G1",
	"lab":      "G2",
	"required": "G3",
	"snapshot": "S1",
	"session":  "S2A",
	"files":    "S2B",
	"comments": "S3",
	"device":   "H",
	"parallel": "D3",
	"all":      "*",
}

var nextTasks = []struct {
	id, needs string
	entries   []string
}{
	{"CFG", "", []string{
		"local F01 F02",
		"vps F01 F02",
	}},
	{"GOV", "", []string{
		"pg C01 C02 C03 C04 C06 C07 C08 C09 C12 X06 Z02 Z08 Z09 V02 V07",
		"http C02 C03 C04 C08 C09 C12 X06 Z02 Z03 V02 V07",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"ART", "GOV", []string{
		"runtime F03 F04 X16 V01",
		"http F03 F04 X16 V01",
		"linux F03 F04",
		"macos F03 F04",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"APR", "GOV", []string{
		"pg W04 W09 W10 X46 V03",
		"http W04 W09 W10 W13 X46 V03",
		"hosted W04 W10 X46 V03",
		"self W04 W10 X46 V03",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"W1", "CFG ART APR", []string{
		"pg W01 W02 W03 W04 W05 W06 W07 W08 X03 X28 X46 X54 V05 V06",
		"http W01 W02 W03 W04 W05 W06 W07 W08 X03 X28 X46 X54 Z10 V05 V06 V15",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"PREF", "W1", []string{
		"pg W11 W12 X55 Z02 Z13 V04 V07",
		"http W11 W12 X55 Z02 Z13 V04 V07",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"W2", "PREF", []string{
		"hosted C02 C05 C10 W01 W02 W03 W04 W05 W06 W07 W08 W09 W10 W11 W12 W13 W14 X03 X28 X46 X53 X54 X55 Z01 Z10 Z13 V02 V03 V04 V05 V06 V07 V15",
		"self C02 C05 C10 W01 W02 W03 W04 W05 W06 W07 W08 W09 W10 W11 W12 W13 W14 X03 X28 X46 X53 X54 X55 Z01 Z10 Z13 V02 V03 V04 V05 V06 V07 V15",
		"proxy C05 C10 W13 Z01 Z10",
	}},
	{"W3", "W1", []string{
		"pg H01 H02 H03 H04 X29 X58 Z16 V07",
		"hosted H01 H02 H03 H04 X29 X58 Z16 V07",
		"self H01 H02 H03 H04 X29 X58 Z16 V07",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"TEAM", "W2 W3", []string{
		"hosted F02 F03 F04 W10 W14 C02 C05 C12 X37 X41 Z12 Z16 V01 V02 V03 V04 V05 V06 V07",
		"self F02 F03 F04 W10 W14 C02 C05 C12 X37 X41 Z12 Z16 V01 V02 V03 V04 V05 V06 V07",
		"integration C11 X37 X41 X72 Z01 Z12 Z16 V17 V18",
		"linux C11",
		"macos C11",
		"hosted-load C10 W05 X54 Z10 V18",
		"self-load C10 W05 X54 Z10 V18",
	}},
	{"G1", "TEAM", []string{
		"http G01 G02 G03 G04 G05 G06 G07 G08 X66 Z02 Z12 V08",
		"provider G01 G02 G03 G04 G05 G06 G07 G08 X66 V08",
		"hosted G01 G03 G05 G07 G08 Z12 V08",
		"self G01 G03 G05 G07 G08 Z12 V08",
		"hosted-load V18",
		"self-load V18",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"G2", "G1", []string{
		"lab G09 G10 G11 G12 G13 G14 G15 H01 X29 X32 X58 Z03 Z05 Z06 Z12 V09 V10",
		"pg G11 G12 G13 G14 G15 H01 X29 X58 Z03 Z05 Z06 V02 V09 V10",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"G3", "G2", []string{
		"pg C02 G07 G10 G11 G13 G14 G15 G16 G17 G18 G19 G20 G21 G22 H01 X02 X22 X23 X26 X29 X31 X34 X37 X58 X72 Z04 Z05 Z07 Z12 Z14 V07 V09 V10 V11",
		"hosted G07 G15 G16 G17 G18 G19 G20 G21 G22 H01 X02 X22 X23 X26 X29 X31 X58 Z05 Z12 V08 V09 V10 V11",
		"self G07 G15 G16 G17 G18 G19 G20 G21 G22 H01 X02 X22 X23 X26 X29 X31 X58 Z05 Z12 V08 V09 V10 V11",
		"provider G10 G11 G12 G13 G14 G15 G17 G19 G20 Z03 Z04 Z05 Z06 Z07 V09 V11",
		"hosted-load V18",
		"self-load V18",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"S1", "TEAM", []string{
		"pg S01 S02 S03 S04 X09 X17 Z09 V12",
		"hosted S01 S02 S03 S04 X09 X10 X17 V12",
		"self S01 S02 S03 S04 X09 X10 X17 V12",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"S2A", "S1", []string{
		"pg S05 S06 S07 X10 X11 X18 Z15 V13",
		"hosted S05 S06 S07 X10 X11 X18 V13",
		"self S05 S06 S07 X10 X11 X18 V13",
		"node-ws S05 S06 S07 X11 Z15 V13",
		"node-pull S05 S06 S07 X11 Z15 V13",
		"plugin-ws S05 S06 S07 X11 Z15 V13",
		"plugin-pull S05 S06 S07 X11 Z15 V13",
		"workspace C11 Z15",
		"isolated C11 Z15",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"S2B", "S2A", []string{
		"pg S08 S09 X13 X15 X35 X37 Z09 V13",
		"hosted S08 S09 X13 X15 X35 X37 V13",
		"self S08 S09 X13 X15 X35 X37 V13",
		"node-ws S08 S09 X13 X15 Z09 Z15 V13",
		"node-pull S08 S09 X13 X15 Z09 Z15 V13",
		"plugin-ws S08 S09 X13 X15 Z09 Z15 V13",
		"plugin-pull S08 S09 X13 X15 Z09 Z15 V13",
		"workspace C11 Z15",
		"isolated C11 Z15",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"S3", "TEAM", []string{
		"pg S10 S11 S12 S13 X24 X36 V14",
		"hosted S10 S11 S12 S13 X24 X36 V14",
		"self S10 S11 S12 S13 X24 X36 V14",
		"unicode S10 S11 V14",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"LOGIN", "TEAM", []string{
		"pg C05 H07 X56 V15",
		"hosted C05 H07 W07 X56 V15",
		"self C05 H07 W07 X56 V15",
		"direct-login H07 X56 V15",
		"federated-login H07 X56 V15",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"H", "LOGIN", []string{
		"pg H03 H05 H06 H07 H08 X56 Z13 V15",
		"hosted H03 H05 H06 H07 H08 X56 Z13 V15",
		"self H03 H05 H06 H07 H08 X56 Z13 V15",
		"hosted-device H05 H06 H07 H08 X56 Z13 V15",
		"self-device H05 H06 H07 H08 X56 Z13 V15",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"D1", "GOV", []string{
		"pg D01 D02 D03 D04 X45 Z11 V16",
		"runtime D01 D02 D03 D04 X45 V16",
		"hosted D01 D02 D03 V16",
		"self D01 D02 D03 V16",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"D2", "D1", []string{
		"pg D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 X41 X45 X69 Z11 V16",
		"runtime D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 X41 X45 X69 Z11 V16",
		"restore C01 C02 C03 C06 C07 C12 Z02 Z08 Z09",
	}},
	{"D3", "D2", []string{
		"node-ws D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 D11 D12 X45 X52 X68 X69 Z11 Z15 V16",
		"node-pull D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 D11 D12 X45 X52 X68 X69 Z11 Z15 V16",
		"plugin-ws D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 D11 D12 X45 X52 X68 X69 Z11 Z15 V16",
		"plugin-pull D01 D02 D03 D04 D05 D06 D07 D08 D09 D10 D11 D12 X45 X52 X68 X69 Z11 Z15 V16",
		"workspace C11 D12 Z15",
		"isolated C11 D12 Z15",
		"clocks D11 X52 X68",
		"integration C11 Z12 Z15 V17",
	}},
}

func targetCells(profile string) []string {
	last, ok := targetTask[profile]
	if !ok {
		return nil
	}
	selected := map[string]bool{last: true}
	var cells []string
	for i := len(nextTasks) - 1; i >= 0; i-- {
		task := nextTasks[i]
		if last != "*" && !selected[task.id] {
			continue
		}
		for _, id := range strings.Fields(task.needs) {
			selected[id] = true
		}
		for _, entry := range task.entries {
			fields := strings.Fields(entry)
			for _, scenario := range fields[1:] {
				cells = append(cells, task.id+"/"+scenario+"/"+fields[0])
			}
		}
	}
	return cells
}
