import SwiftUI
import UniformTypeIdentifiers

struct LibraryView: View {
    @EnvironmentObject private var library: LibraryStore
    @EnvironmentObject private var voices: VoiceStore
    @State private var importing = false
    @State private var path: [Book] = []

    var body: some View {
        NavigationStack(path: $path) {
            Group {
                if library.books.isEmpty {
                    emptyState
                } else {
                    List {
                        ForEach(library.books) { book in
                            NavigationLink(value: book) {
                                VStack(alignment: .leading, spacing: 4) {
                                    Text(book.title)
                                        .font(.headline)
                                    Text(book.format.rawValue.uppercased())
                                        .font(.caption)
                                        .foregroundStyle(.secondary)
                                }
                                .padding(.vertical, 4)
                            }
                        }
                        .onDelete { offsets in
                            offsets.map { library.books[$0] }.forEach(library.delete)
                        }
                    }
                }
            }
            .navigationTitle("本地阅读")
            .navigationDestination(for: Book.self) { book in
                ReaderView(book: book)
            }
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    Button {
                        importing = true
                    } label: {
                        Label("打开文件", systemImage: "folder")
                    }
                }
                ToolbarItem(placement: .topBarLeading) {
                    NavigationLink {
                        VoicePickerView()
                    } label: {
                        Label("声音", systemImage: "waveform")
                    }
                }
            }
            .fileImporter(
                isPresented: $importing,
                allowedContentTypes: [.plainText, .text, .pdf, .epubBook],
                allowsMultipleSelection: true
            ) { result in
                switch result {
                case .success(let urls):
                    library.importPickedFiles(urls)
                case .failure(let error):
                    library.importError = error.localizedDescription
                }
            }
            .alert("无法打开文件", isPresented: Binding(
                get: { library.importError != nil },
                set: { if !$0 { library.importError = nil } }
            )) {
                Button("好", role: .cancel) { library.importError = nil }
            } message: {
                Text(library.importError ?? "")
            }
            .task {
                await voices.refresh()
            }
        }
    }

    private var emptyState: some View {
        VStack(spacing: 16) {
            Image(systemName: "book")
                .font(.system(size: 42))
                .foregroundStyle(.secondary)
            Text("还没有书")
                .font(.title2)
            Text("点右上角打开本机的 TXT、EPUB 或 PDF。这个阅读器不联网找书，也不下载远程图书。")
                .font(.body)
                .foregroundStyle(.secondary)
                .multilineTextAlignment(.center)
                .padding(.horizontal, 28)
            Button("从文件中打开") {
                importing = true
            }
            .buttonStyle(.borderedProminent)
        }
    }
}
