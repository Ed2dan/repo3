import Foundation
import SwiftEdgeTTS

struct ReaderVoice: Identifiable, Hashable {
    var id: String { shortName }
    var shortName: String
    var locale: String
    var gender: String
}

@MainActor
final class VoiceStore: ObservableObject {
    @Published private(set) var voices: [ReaderVoice] = VoiceStore.fallbackVoices
    @Published private(set) var statusText = "正在读取可用声音…"
    @Published var selectedVoiceID: String {
        didSet { UserDefaults.standard.set(selectedVoiceID, forKey: Self.voiceKey) }
    }
    @Published var rateChoice: RateChoice {
        didSet { UserDefaults.standard.set(rateChoice.rawValue, forKey: Self.rateKey) }
    }

    enum RateChoice: String, CaseIterable, Identifiable {
        case slower
        case normal
        case faster

        var id: String { rawValue }

        var title: String {
            switch self {
            case .slower: return "较慢"
            case .normal: return "正常"
            case .faster: return "较快"
            }
        }

        var edgeRate: String {
            switch self {
            case .slower: return "-20%"
            case .normal: return "+0%"
            case .faster: return "+20%"
            }
        }
    }

    private let service = EdgeTTSService()
    private static let voiceKey = "selectedVoice"
    private static let rateKey = "speechRate"

    init() {
        selectedVoiceID = UserDefaults.standard.string(forKey: Self.voiceKey) ?? "zh-CN-XiaoxiaoNeural"
        if let raw = UserDefaults.standard.string(forKey: Self.rateKey),
           let saved = RateChoice(rawValue: raw) {
            rateChoice = saved
        } else {
            rateChoice = .normal
        }
    }

    var selectedVoice: ReaderVoice {
        voices.first { $0.shortName == selectedVoiceID } ?? voices[0]
    }

    func refresh() async {
        do {
            let groups = try await service.getAvailableVoices(languageCode: nil)
            var seen = Set<String>()
            var loaded: [ReaderVoice] = []
            for voice in groups.values.flatMap({ $0 }) {
                guard seen.insert(voice.shortName).inserted else { continue }
                loaded.append(ReaderVoice(shortName: voice.shortName, locale: voice.locale, gender: voice.gender))
            }
            loaded.sort {
                if $0.locale == $1.locale { return $0.shortName < $1.shortName }
                return $0.locale < $1.locale
            }
            guard !loaded.isEmpty else {
                statusText = "声音列表是空的，暂时使用内置的常用声音。"
                return
            }
            voices = loaded
            if !loaded.contains(where: { $0.shortName == selectedVoiceID }) {
                selectedVoiceID = loaded.first(where: { $0.shortName == "zh-CN-XiaoxiaoNeural" })?.shortName ?? loaded[0].shortName
            }
            statusText = "共 \(loaded.count) 个声音，来自 Microsoft Edge 在线朗读。"
        } catch {
            statusText = "暂时读不到在线声音列表，先用常用声音。\(error.localizedDescription)"
        }
    }

    static let fallbackVoices: [ReaderVoice] = [
        ReaderVoice(shortName: "zh-CN-XiaoxiaoNeural", locale: "zh-CN", gender: "Female"),
        ReaderVoice(shortName: "zh-CN-XiaoyiNeural", locale: "zh-CN", gender: "Female"),
        ReaderVoice(shortName: "zh-CN-YunjianNeural", locale: "zh-CN", gender: "Male"),
        ReaderVoice(shortName: "zh-CN-YunxiNeural", locale: "zh-CN", gender: "Male"),
        ReaderVoice(shortName: "zh-CN-YunxiaNeural", locale: "zh-CN", gender: "Male"),
        ReaderVoice(shortName: "zh-CN-YunyangNeural", locale: "zh-CN", gender: "Male"),
        ReaderVoice(shortName: "zh-CN-liaoning-XiaobeiNeural", locale: "zh-CN-liaoning", gender: "Female"),
        ReaderVoice(shortName: "zh-CN-shaanxi-XiaoniNeural", locale: "zh-CN-shaanxi", gender: "Female"),
        ReaderVoice(shortName: "en-US-EmmaMultilingualNeural", locale: "en-US", gender: "Female"),
        ReaderVoice(shortName: "en-US-JennyNeural", locale: "en-US", gender: "Female"),
        ReaderVoice(shortName: "en-US-GuyNeural", locale: "en-US", gender: "Male")
    ]
}
