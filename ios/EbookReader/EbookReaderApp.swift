import SwiftUI

@main
struct EbookReaderApp: App {
    @StateObject private var library = LibraryStore()
    @StateObject private var voices = VoiceStore()

    var body: some Scene {
        WindowGroup {
            LibraryView()
                .environmentObject(library)
                .environmentObject(voices)
                .onOpenURL { url in
                    library.importOpenedFile(url)
                }
        }
    }
}
