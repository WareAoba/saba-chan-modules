import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;

// 실측 모드가 콘솔 명령 누락과 백업 범위 누락을 찾아내는지 확인하는 시험 서버.
public class TrialGame {
    private static void save() throws IOException {
        Files.createDirectories(Path.of("world"));
        Files.writeString(Path.of("world", "level.dat"), "saved\n", CREATE, APPEND);
        Files.writeString(Path.of("notes.txt"), "note\n", CREATE, APPEND);
    }

    public static void main(String[] args) throws IOException {
        System.out.println("Starting trialgame on port " + args[0]);
        System.out.println("Done, type help");
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = input.readLine()) != null) {
            String command = line.strip();
            if (command.equals("help")) {
                System.out.println("Commands: say <message>, save, stop");
            } else if (command.startsWith("say ")) {
                System.out.println("[Server] " + command.substring(4));
            } else if (command.equals("save")) {
                save();
                System.out.println("Saved");
            } else if (command.equals("stop")) {
                save();
                System.out.println("Saved and stopped");
                return;
            }
        }
    }
}
