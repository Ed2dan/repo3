import Foundation
import UniformTypeIdentifiers

@MainActor
final class LibraryStore: ObservableObject {
    @Published private(set) var books: [Book] = []
    @Published var importError: String?

    private let fileManager = FileManager.default

    init() {
        createDirectories()
        load()
    }

    var booksDirectory: URL {
        documentsDirectory.appendingPathComponent("Books", isDirectory: true)
    }

    func fileURL(for book: Book) -> URL {
        booksDirectory.appendingPathComponent(book.fileName)
    }

    func importPickedFiles(_ urls: [URL]) {
        for url in urls {
            importFile(url)
        }
    }

    func importOpenedFile(_ url: URL) {
        importFile(url)
    }

    func delete(_ book: Book) {
        let url = fileURL(for: book)
        try? fileManager.removeItem(at: url)
        books.removeAll { $0.id == book.id }
        UserDefaults.standard.removeObject(forKey: progressKey(book.id))
        save()
    }

    func progress(for book: Book) -> ReadingProgress {
        guard let data = UserDefaults.standard.data(forKey: progressKey(book.id)),
              let progress = try? JSONDecoder().decode(ReadingProgress.self, from: data) else {
            return ReadingProgress(chapterIndex: 0, paragraphIndex: 0)
        }
        return progress
    }

    func saveProgress(_ progress: ReadingProgress, for book: Book) {
        if let data = try? JSONEncoder().encode(progress) {
            UserDefaults.standard.set(data, forKey: progressKey(book.id))
        }
    }

    private func importFile(_ url: URL) {
        let accessed = url.startAccessingSecurityScopedResource()
        defer {
            if accessed { url.stopAccessingSecurityScopedResource() }
        }

        guard let format = BookFormat.detect(url: url) else {
            importError = ReaderError.unsupported.localizedDescription
            return
        }

        do {
            createDirectories()
            let id = UUID()
            let storedName = "\(id.uuidString).\(url.pathExtension.lowercased())"
            let destination = booksDirectory.appendingPathComponent(storedName)
            if fileManager.fileExists(atPath: destination.path) {
                try fileManager.removeItem(at: destination)
            }
            try fileManager.copyItem(at: url, to: destination)

            let parsed = try BookParser.parse(url: destination, format: format)
            let title = parsed.title.isEmpty ? url.deletingPathExtension().lastPathComponent : parsed.title
            let book = Book(id: id, title: title, fileName: storedName, format: format, addedAt: Date())
            books.insert(book, at: 0)
            save()
            importError = nil
        } catch {
            importError = error.localizedDescription
        }
    }

    private func load() {
        let url = indexURL
        guard let data = try? Data(contentsOf: url),
              let decoded = try? JSONDecoder().decode([Book].self, from: data) else {
            books = []
            return
        }
        books = decoded.filter { fileManager.fileExists(atPath: fileURL(for: $0).path) }
    }

    private func save() {
        guard let data = try? JSONEncoder().encode(books) else { return }
        try? data.write(to: indexURL, options: .atomic)
    }

    private func createDirectories() {
        try? fileManager.createDirectory(at: booksDirectory, withIntermediateDirectories: true)
    }

    private var documentsDirectory: URL {
        fileManager.urls(for: .documentDirectory, in: .userDomainMask)[0]
    }

    private var indexURL: URL {
        documentsDirectory.appendingPathComponent("library.json")
    }

    private func progressKey(_ id: UUID) -> String {
        "progress.\(id.uuidString)"
    }
}

extension UTType {
    static var epubBook: UTType {
        UTType(filenameExtension: "epub") ?? .data
    }
}
