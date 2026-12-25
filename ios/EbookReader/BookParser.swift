import Foundation
import PDFKit
import ZIPFoundation

enum BookParser {
    static func parse(url: URL, format: BookFormat) throws -> ParsedBook {
        switch format {
        case .text:
            return try parseText(url: url)
        case .epub:
            return try parseEPUB(url: url)
        case .pdf:
            return try parsePDF(url: url)
        }
    }

    private static func parseText(url: URL) throws -> ParsedBook {
        let data = try Data(contentsOf: url)
        guard let text = decodeText(data)?.trimmingCharacters(in: .whitespacesAndNewlines), !text.isEmpty else {
            throw ReaderError.empty
        }
        let title = url.deletingPathExtension().lastPathComponent
        return ParsedBook(title: title, chapters: splitLongText(text, fallbackTitle: title))
    }

    private static func parsePDF(url: URL) throws -> ParsedBook {
        guard let document = PDFDocument(url: url) else {
            throw ReaderError.unreadable("无法打开这个 PDF。")
        }
        var chapters: [Chapter] = []
        for index in 0..<document.pageCount {
            let pageText = document.page(at: index)?.string?
                .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            if pageText.isEmpty { continue }
            chapters.append(Chapter(id: chapters.count, title: "第 \(index + 1) 页", text: pageText))
        }
        guard !chapters.isEmpty else { throw ReaderError.empty }
        let title = (document.documentAttributes?[PDFDocumentAttribute.titleAttribute] as? String)?
            .trimmingCharacters(in: .whitespacesAndNewlines)
        let fallback = url.deletingPathExtension().lastPathComponent
        return ParsedBook(title: (title?.isEmpty == false ? title! : fallback), chapters: chapters)
    }

    private static func parseEPUB(url: URL) throws -> ParsedBook {
        let archive: Archive
        do {
            archive = try Archive(url: url, accessMode: .read)
        } catch {
            throw ReaderError.unreadable("无法打开这个 EPUB。")
        }

        guard let containerData = try? archive.extractData(path: "META-INF/container.xml"),
              let container = String(data: containerData, encoding: .utf8),
              let opfPath = firstMatch(in: container, pattern: #"full-path\s*=\s*["']([^"']+)["']"#) else {
            throw ReaderError.unreadable("EPUB 缺少目录文件。")
        }

        guard let opfData = try? archive.extractData(path: opfPath),
              let opf = String(data: opfData, encoding: .utf8) else {
            throw ReaderError.unreadable("无法读取 EPUB 目录。")
        }

        let opfDirectory = (opfPath as NSString).deletingLastPathComponent
        let title = firstMatch(in: opf, pattern: #"<dc:title[^>]*>([^<]+)</dc:title>"#)?
            .trimmingCharacters(in: .whitespacesAndNewlines)
            ?? url.deletingPathExtension().lastPathComponent

        var manifest: [String: String] = [:]
        let itemPattern = #"<item\b[^>]*>"#
        for itemTag in matches(in: opf, pattern: itemPattern) {
            guard let itemID = attribute("id", in: itemTag),
                  let href = attribute("href", in: itemTag) else { continue }
            let media = attribute("media-type", in: itemTag) ?? ""
            if media.contains("html") || href.lowercased().hasSuffix(".xhtml") || href.lowercased().hasSuffix(".html") || href.lowercased().hasSuffix(".htm") {
                manifest[itemID] = href
            }
        }

        var chapters: [Chapter] = []
        let spinePattern = #"<itemref\b[^>]*>"#
        for itemref in matches(in: opf, pattern: spinePattern) {
            guard let idref = attribute("idref", in: itemref),
                  let href = manifest[idref] else { continue }
            let entryPath = join(directory: opfDirectory, href: href.removingPercentEncoding ?? href)
            guard let data = try? archive.extractData(path: entryPath) else { continue }
            let html = decodeText(data) ?? ""
            let text = plainText(fromHTML: html)
            guard !text.isEmpty else { continue }
            let chapterTitle = firstMatch(in: html, pattern: #"<title[^>]*>([^<]+)</title>"#)?
                .trimmingCharacters(in: .whitespacesAndNewlines)
            let heading = firstMatch(in: html, pattern: #"<h[1-3][^>]*>([\s\S]*?)</h[1-3]>"#)
                .map { plainText(fromHTML: $0) }
            let name = [heading, chapterTitle].compactMap { value -> String? in
                guard let value, !value.isEmpty else { return nil }
                return value
            }.first ?? "第 \(chapters.count + 1) 章"
            chapters.append(Chapter(id: chapters.count, title: name, text: text))
        }

        guard !chapters.isEmpty else { throw ReaderError.empty }
        return ParsedBook(title: title, chapters: chapters)
    }

    private static func splitLongText(_ text: String, fallbackTitle: String) -> [Chapter] {
        let normalized = text.replacingOccurrences(of: "\r\n", with: "\n")
        let blocks = normalized.components(separatedBy: "\n\n")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }

        if blocks.count >= 3, blocks.allSatisfy({ $0.count < 4000 }) {
            return blocks.enumerated().map { index, block in
                let firstLine = block.split(separator: "\n", maxSplits: 1).first.map(String.init) ?? fallbackTitle
                let title = firstLine.count <= 24 ? firstLine : "第 \(index + 1) 节"
                return Chapter(id: index, title: title, text: block)
            }
        }

        let limit = 3500
        if normalized.count <= limit {
            return [Chapter(id: 0, title: fallbackTitle, text: normalized)]
        }

        var chapters: [Chapter] = []
        var current = ""
        for paragraph in normalized.components(separatedBy: "\n") {
            if current.count + paragraph.count + 1 > limit, !current.isEmpty {
                chapters.append(Chapter(id: chapters.count, title: "第 \(chapters.count + 1) 节", text: current))
                current = paragraph
            } else {
                current += (current.isEmpty ? "" : "\n") + paragraph
            }
        }
        if !current.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            chapters.append(Chapter(id: chapters.count, title: "第 \(chapters.count + 1) 节", text: current))
        }
        return chapters
    }

    static func paragraphs(in text: String) -> [String] {
        let parts = text
            .replacingOccurrences(of: "\r\n", with: "\n")
            .components(separatedBy: "\n")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
        var result: [String] = []
        for part in parts {
            result.append(contentsOf: chunk(part, limit: 900))
        }
        return result
    }

    private static func chunk(_ text: String, limit: Int) -> [String] {
        guard text.count > limit else { return [text] }
        var chunks: [String] = []
        var current = ""
        for sentence in text.split(whereSeparator: { "。！？.!?；;".contains($0) }) {
            let piece = String(sentence)
            if current.count + piece.count > limit, !current.isEmpty {
                chunks.append(current)
                current = piece
            } else {
                current += piece
            }
        }
        if !current.isEmpty { chunks.append(current) }
        return chunks.isEmpty ? [text] : chunks
    }

    private static func decodeText(_ data: Data) -> String? {
        if let text = String(data: data, encoding: .utf8) { return text }
        if let text = String(data: data, encoding: .utf16) { return text }
        let gb18030 = String.Encoding(rawValue: CFStringConvertEncodingToNSStringEncoding(CFStringEncoding(CFStringEncodings.GB_18030_2000.rawValue)))
        return String(data: data, encoding: gb18030)
    }

    private static func plainText(fromHTML html: String) -> String {
        var text = html
        let removals = [
            #"(?is)<script\b[^>]*>.*?</script>"#,
            #"(?is)<style\b[^>]*>.*?</style>"#,
            #"(?is)<head\b[^>]*>.*?</head>"#
        ]
        for pattern in removals {
            text = text.replacingOccurrences(of: pattern, with: " ", options: .regularExpression)
        }
        text = text.replacingOccurrences(of: #"(?i)<br\s*/?>"#, with: "\n", options: .regularExpression)
        text = text.replacingOccurrences(of: #"(?i)</p>"#, with: "\n\n", options: .regularExpression)
        text = text.replacingOccurrences(of: #"(?i)</h[1-6]>"#, with: "\n\n", options: .regularExpression)
        text = text.replacingOccurrences(of: #"(?i)</div>"#, with: "\n", options: .regularExpression)
        text = text.replacingOccurrences(of: #"<[^>]+>"#, with: "", options: .regularExpression)
        let entities = [
            "&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">",
            "&quot;": "\"", "&#39;": "'", "&apos;": "'"
        ]
        for (entity, value) in entities {
            text = text.replacingOccurrences(of: entity, with: value)
        }
        let lines = text
            .replacingOccurrences(of: "\r\n", with: "\n")
            .components(separatedBy: "\n")
            .map { $0.replacingOccurrences(of: #"\s+"#, with: " ", options: .regularExpression).trimmingCharacters(in: .whitespaces) }
        return lines
            .filter { !$0.isEmpty }
            .joined(separator: "\n")
            .trimmingCharacters(in: .whitespacesAndNewlines)
    }

    private static func matches(in text: String, pattern: String) -> [String] {
        guard let regex = try? NSRegularExpression(pattern: pattern) else { return [] }
        let range = NSRange(text.startIndex..., in: text)
        return regex.matches(in: text, range: range).compactMap { match in
            guard let range = Range(match.range, in: text) else { return nil }
            return String(text[range])
        }
    }

    private static func firstMatch(in text: String, pattern: String) -> String? {
        guard let regex = try? NSRegularExpression(pattern: pattern) else { return nil }
        let range = NSRange(text.startIndex..., in: text)
        guard let match = regex.firstMatch(in: text, range: range), match.numberOfRanges > 1,
              let captured = Range(match.range(at: 1), in: text) else { return nil }
        return String(text[captured])
    }

    private static func attribute(_ name: String, in tag: String) -> String? {
        firstMatch(in: tag, pattern: #"\#(name)\s*=\s*"([^"]+)""#)
            ?? firstMatch(in: tag, pattern: #"\#(name)\s*=\s*'([^']+)'"#)
    }

    private static func join(directory: String, href: String) -> String {
        let cleaned = href.split(separator: "#", maxSplits: 1).first.map(String.init) ?? href
        let combined: String
        if directory.isEmpty || directory == "." {
            combined = cleaned
        } else {
            combined = directory + "/" + cleaned
        }
        var stack: [String] = []
        for part in combined.split(separator: "/") {
            if part == "." || part.isEmpty { continue }
            if part == ".." {
                _ = stack.popLast()
                continue
            }
            stack.append(String(part))
        }
        return stack.joined(separator: "/")
    }
}

private extension Archive {
    func extractData(path: String) throws -> Data {
        let entry = self[path] ?? first { candidate in
            (candidate.path as NSString).lastPathComponent == (path as NSString).lastPathComponent
        }
        guard let entry else {
            throw ReaderError.unreadable("EPUB 中缺少 \(path)。")
        }
        var data = Data()
        _ = try extract(entry) { chunk in
            data.append(chunk)
        }
        return data
    }
}
