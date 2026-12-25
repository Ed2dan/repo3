import SwiftUI

struct VoicePickerView: View {
    @EnvironmentObject private var voices: VoiceStore
    @State private var query = ""

    var body: some View {
        List {
            Section {
                Text(voices.statusText)
                    .font(.footnote)
                    .foregroundStyle(.secondary)
                Picker("语速", selection: $voices.rateChoice) {
                    ForEach(VoiceStore.RateChoice.allCases) { choice in
                        Text(choice.title).tag(choice)
                    }
                }
                .pickerStyle(.segmented)
            }

            ForEach(groupedKeys, id: \.self) { locale in
                Section(locale) {
                    ForEach(grouped[locale] ?? []) { voice in
                        Button {
                            voices.selectedVoiceID = voice.shortName
                        } label: {
                            HStack {
                                VStack(alignment: .leading, spacing: 2) {
                                    Text(voice.shortName)
                                        .foregroundStyle(.primary)
                                    Text(genderTitle(voice.gender))
                                        .font(.caption)
                                        .foregroundStyle(.secondary)
                                }
                                Spacer()
                                if voices.selectedVoiceID == voice.shortName {
                                    Image(systemName: "checkmark")
                                }
                            }
                        }
                    }
                }
            }
        }
        .navigationTitle("朗读声音")
        .searchable(text: $query, prompt: "搜索声音或语言")
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("刷新") {
                    Task { await voices.refresh() }
                }
            }
        }
        .task {
            if voices.voices.count <= VoiceStore.fallbackVoices.count {
                await voices.refresh()
            }
        }
    }

    private var filtered: [ReaderVoice] {
        let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return voices.voices }
        return voices.voices.filter {
            $0.shortName.localizedCaseInsensitiveContains(trimmed)
                || $0.locale.localizedCaseInsensitiveContains(trimmed)
                || $0.gender.localizedCaseInsensitiveContains(trimmed)
        }
    }

    private var grouped: [String: [ReaderVoice]] {
        Dictionary(grouping: filtered, by: \.locale)
    }

    private var groupedKeys: [String] {
        grouped.keys.sorted()
    }

    private func genderTitle(_ gender: String) -> String {
        switch gender.lowercased() {
        case "female": return "女声"
        case "male": return "男声"
        default: return gender
        }
    }
}
