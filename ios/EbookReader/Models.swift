import Foundation

struct Book: Identifiable, Codable, Hashable {
    var id: UUID
    var title: String
    var fileName: String
    var format: BookFormat
    var addedAt: Date
}

enum BookFormat: String, Codable, Hashable {
    case text
    case epub
    case pdf

    static func detect(url: URL) -> BookFormat? {
        switch url.pathExtension.lowercased() {
        case "txt", "text", "md":
            return .text
        case "epub":
            return .epub
        case "pdf":
            return .pdf
        default:
            return nil
        }
    }
}

struct Chapter: Identifiable, Hashable {
    var id: Int
    var title: String
    var text: String
}

struct ParsedBook: Hashable {
    var title: String
    var chapters: [Chapter]
}

struct ReadingProgress: Codable, Hashable {
    var chapterIndex: Int
    var paragraphIndex: Int
}

enum ReaderError: LocalizedError {
    case unsupported
    case empty
    case unreadable(String)

    var errorDescription: String? {
        switch self {
        case .unsupported:
            return "只支持本机的 TXT、EPUB 和 PDF。"
        case .empty:
            return "这个文件里没有可阅读的文字。"
        case .unreadable(let detail):
            return detail
        }
    }
}
