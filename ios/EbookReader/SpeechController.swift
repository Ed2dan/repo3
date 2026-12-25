import AVFoundation
import Foundation
import SwiftEdgeTTS

@MainActor
final class SpeechController: NSObject, ObservableObject, AVAudioPlayerDelegate {
    @Published private(set) var isSpeaking = false
    @Published private(set) var statusText = ""
    @Published var paragraphIndex = 0

    private let service = EdgeTTSService()
    private var player: AVAudioPlayer?
    private var playbackContinuation: CheckedContinuation<Void, Error>?
    private var speakTask: Task<Void, Never>?
    private var paragraphs: [String] = []
    private var voiceID = "zh-CN-XiaoxiaoNeural"
    private var rate = "+0%"

    func start(paragraphs: [String], from index: Int, voiceID: String, rate: String) {
        stop()
        guard !paragraphs.isEmpty else {
            statusText = "这一章没有可朗读的文字。"
            return
        }
        self.paragraphs = paragraphs
        self.paragraphIndex = min(max(index, 0), paragraphs.count - 1)
        self.voiceID = voiceID
        self.rate = rate
        isSpeaking = true
        statusText = "正在准备朗读…"
        speakTask = Task { [weak self] in
            await self?.run()
        }
    }

    func stop() {
        speakTask?.cancel()
        speakTask = nil
        player?.stop()
        player = nil
        if let playbackContinuation {
            self.playbackContinuation = nil
            playbackContinuation.resume(throwing: CancellationError())
        }
        try? AVAudioSession.sharedInstance().setActive(false, options: .notifyOthersOnDeactivation)
        isSpeaking = false
        statusText = ""
    }

    private func run() async {
        do {
            try configureSession()
            var nextFile: URL?
            var index = paragraphIndex
            while index < paragraphs.count {
                try Task.checkCancellation()
                paragraphIndex = index
                statusText = "正在朗读第 \(index + 1) / \(paragraphs.count) 段"
                let currentFile: URL
                if let nextFile {
                    currentFile = nextFile
                } else {
                    currentFile = try await synthesize(paragraphs[index], index: index)
                }

                let upcoming = index + 1
                async let prefetch: URL? = prefetchParagraph(at: upcoming)

                try await play(currentFile)
                nextFile = try await prefetch
                index += 1
            }
            isSpeaking = false
            statusText = "这一章读完了。"
        } catch is CancellationError {
            isSpeaking = false
        } catch {
            isSpeaking = false
            statusText = "朗读失败：\(error.localizedDescription)"
        }
    }

    private func prefetchParagraph(at index: Int) async throws -> URL? {
        guard index < paragraphs.count else { return nil }
        return try await synthesize(paragraphs[index], index: index)
    }

    private func synthesize(_ text: String, index: Int) async throws -> URL {
        let url = FileManager.default.temporaryDirectory
            .appendingPathComponent("reader-\(index)-\(UUID().uuidString).mp3")
        _ = try await service.synthesize(
            text: text,
            voice: voiceID,
            outputURL: url,
            rate: rate,
            volume: nil,
            pitch: nil
        )
        return url
    }

    private func play(_ url: URL) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            do {
                let player = try AVAudioPlayer(contentsOf: url)
                player.delegate = self
                self.player = player
                self.playbackContinuation = continuation
                if !player.play() {
                    self.playbackContinuation = nil
                    continuation.resume(throwing: ReaderError.unreadable("无法播放朗读音频。"))
                }
            } catch {
                continuation.resume(throwing: error)
            }
        }
    }

    private func configureSession() throws {
        let session = AVAudioSession.sharedInstance()
        try session.setCategory(.playback, mode: .spokenAudio)
        try session.setActive(true)
    }

    nonisolated func audioPlayerDidFinishPlaying(_ player: AVAudioPlayer, successfully flag: Bool) {
        Task { @MainActor in
            guard let continuation = self.playbackContinuation else { return }
            self.playbackContinuation = nil
            if flag {
                continuation.resume()
            } else {
                continuation.resume(throwing: ReaderError.unreadable("朗读音频播放中断。"))
            }
        }
    }
}
