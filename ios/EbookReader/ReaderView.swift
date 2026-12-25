import SwiftUI

struct ReaderView: View {
    let book: Book

    @EnvironmentObject private var library: LibraryStore
    @EnvironmentObject private var voices: VoiceStore
    @StateObject private var speech = SpeechController()
    @State private var parsed: ParsedBook?
    @State private var loadError: String?
    @State private var chapterIndex = 0
    @State private var fontSize = 20.0
    @State private var showChapters = false

    var body: some View {
        Group {
            if let parsed {
                reader(parsed)
            } else if let loadError {
                Text(loadError)
                    .padding()
            } else {
                ProgressView("正在打开…")
            }
        }
        .navigationTitle(parsed?.title ?? book.title)
        .navigationBarTitleDisplayMode(.inline)
        .task {
            load()
        }
        .onDisappear {
            speech.stop()
            persistProgress()
        }
        .onChange(of: speech.paragraphIndex) { _ in
            persistProgress()
        }
    }

    private func reader(_ parsed: ParsedBook) -> some View {
        let chapter = parsed.chapters[chapterIndex]
        let paragraphs = BookParser.paragraphs(in: chapter.text)
        return VStack(spacing: 0) {
            ScrollViewReader { proxy in
                ScrollView {
                    LazyVStack(alignment: .leading, spacing: 14) {
                        Text(chapter.title)
                            .font(.title2.weight(.semibold))
                        ForEach(Array(paragraphs.enumerated()), id: \.offset) { index, paragraph in
                            Text(paragraph)
                                .font(.system(size: fontSize))
                                .lineSpacing(6)
                                .padding(8)
                                .frame(maxWidth: .infinity, alignment: .leading)
                                .background(speech.isSpeaking && speech.paragraphIndex == index ? Color.accentColor.opacity(0.12) : Color.clear)
                                .clipShape(RoundedRectangle(cornerRadius: 8))
                                .id(index)
                        }
                    }
                    .padding()
                }
                .onChange(of: speech.paragraphIndex) { index in
                    withAnimation {
                        proxy.scrollTo(index, anchor: .center)
                    }
                }
            }

            Divider()
            controls(paragraphs: paragraphs, chapterCount: parsed.chapters.count)
        }
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("目录") { showChapters = true }
            }
        }
        .sheet(isPresented: $showChapters) {
            NavigationStack {
                List(parsed.chapters) { chapter in
                    Button {
                        speech.stop()
                        chapterIndex = chapter.id
                        speech.paragraphIndex = 0
                        persistProgress()
                        showChapters = false
                    } label: {
                        HStack {
                            Text(chapter.title)
                                .foregroundStyle(.primary)
                            Spacer()
                            if chapter.id == chapterIndex {
                                Image(systemName: "checkmark")
                            }
                        }
                    }
                }
                .navigationTitle("目录")
                .toolbar {
                    ToolbarItem(placement: .cancellationAction) {
                        Button("关闭") { showChapters = false }
                    }
                }
            }
        }
    }

    private func controls(paragraphs: [String], chapterCount: Int) -> some View {
        VStack(spacing: 10) {
            HStack {
                Text("字号")
                Slider(value: $fontSize, in: 16...32, step: 1)
            }
            HStack {
                Button("上一章") {
                    moveChapter(-1, chapterCount: chapterCount)
                }
                .disabled(chapterIndex == 0)

                Spacer()

                Button {
                    if speech.isSpeaking {
                        speech.stop()
                    } else {
                        speech.start(
                            paragraphs: paragraphs,
                            from: speech.paragraphIndex,
                            voiceID: voices.selectedVoiceID,
                            rate: voices.rateChoice.edgeRate
                        )
                    }
                } label: {
                    Label(speech.isSpeaking ? "停止" : "朗读", systemImage: speech.isSpeaking ? "stop.fill" : "play.fill")
                }
                .buttonStyle(.borderedProminent)

                Spacer()

                Button("下一章") {
                    moveChapter(1, chapterCount: chapterCount)
                }
                .disabled(chapterIndex >= chapterCount - 1)
            }
            NavigationLink {
                VoicePickerView()
            } label: {
                Text("声音：\(voices.selectedVoice.shortName)")
                    .font(.footnote)
            }
            if !speech.statusText.isEmpty {
                Text(speech.statusText)
                    .font(.footnote)
                    .foregroundStyle(.secondary)
            }
        }
        .padding()
    }

    private func load() {
        do {
            let bookURL = library.fileURL(for: book)
            parsed = try BookParser.parse(url: bookURL, format: book.format)
            let progress = library.progress(for: book)
            if let parsed, !parsed.chapters.isEmpty {
                chapterIndex = min(max(progress.chapterIndex, 0), parsed.chapters.count - 1)
                speech.paragraphIndex = max(progress.paragraphIndex, 0)
            }
        } catch {
            loadError = error.localizedDescription
        }
    }

    private func moveChapter(_ delta: Int, chapterCount: Int) {
        let next = chapterIndex + delta
        guard parsed?.chapters.indices.contains(next) == true else { return }
        speech.stop()
        chapterIndex = next
        speech.paragraphIndex = 0
        persistProgress()
        _ = chapterCount
    }

    private func persistProgress() {
        library.saveProgress(
            ReadingProgress(chapterIndex: chapterIndex, paragraphIndex: speech.paragraphIndex),
            for: book
        )
    }
}
