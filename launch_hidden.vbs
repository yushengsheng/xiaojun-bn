Option Explicit

' Both Windows entry points use the same bootstrap and project runtime.
Dim fso, shell, scriptDir, helper, pythonCmd, command, rc, resolveOnly, stream, bytes, probeResults
Set fso = CreateObject("Scripting.FileSystemObject")
Set shell = CreateObject("WScript.Shell")
Set probeResults = CreateObject("Scripting.Dictionary")
probeResults.CompareMode = 1
scriptDir = fso.GetParentFolderName(WScript.ScriptFullName)
helper = fso.BuildPath(scriptDir, "tools\windows_launcher.py")
resolveOnly = False
If WScript.Arguments.Count > 0 Then resolveOnly = (WScript.Arguments(0) = "--resolve")

If Not fso.FileExists(helper) Then Fail "The shared Windows launcher was not found."
pythonCmd = ResolvePython()
If pythonCmd = "" Then Fail "Could not find Python 3.11 or later. Install Python, then try again."
If resolveOnly Then
    If WScript.Arguments.Count <> 2 Then Fail "The runtime result path is missing."
    ' BAT reads UTF-8 after chcp 65001. Remove the BOM before writing the path.
    Set stream = CreateObject("ADODB.Stream")
    stream.Type = 2
    stream.Charset = "utf-8"
    stream.Open
    stream.WriteText pythonCmd
    stream.Position = 0
    stream.Type = 1
    stream.Position = 3
    bytes = stream.Read
    stream.Position = 0
    stream.Write bytes
    stream.SetEOS
    stream.SaveToFile WScript.Arguments(1), 2
    stream.Close
    WScript.Quit 0
End If
shell.CurrentDirectory = scriptDir
command = Quote(pythonCmd) & " -I -S -X utf8 " & Quote(helper)
On Error Resume Next
rc = shell.Run(command, 0, True)
If Err.Number <> 0 Then
    Err.Clear
    On Error GoTo 0
    Fail "Could not start the Python runtime. Run the debug launcher for diagnostics."
End If
On Error GoTo 0
WScript.Quit rc

Sub Fail(message)
    If resolveOnly Then
        WScript.Echo "[ERROR] " & message
    Else
        MsgBox message, vbCritical, "Launch Failed"
    End If
    WScript.Quit 1
End Sub

Function ResolvePython()
    Dim candidate, line, rootPath, folder, bestPath, bestVersion, digits, re
    candidate = fso.BuildPath(scriptDir, ".venv\Scripts\python.exe")
    If Acceptable(candidate) Then
        candidate = ProbePython(Quote(candidate))
        If Acceptable(candidate) Then
            ResolvePython = candidate
            Exit Function
        End If
    End If

    candidate = ProbePython("py -3")
    If Acceptable(candidate) Then
        ResolvePython = candidate
        Exit Function
    End If

    ' Read Unicode PATH entries directly; console output can lose non-ASCII paths.
    For Each line In Split(shell.ExpandEnvironmentStrings("%PATH%"), ";")
        candidate = Replace(Trim(line), Chr(34), "")
        If candidate <> "" Then
            candidate = fso.BuildPath(candidate, "python.exe")
            If Acceptable(candidate) Then
                candidate = ProbePython(Quote(candidate))
                If Acceptable(candidate) Then
                    ResolvePython = candidate
                    Exit Function
                End If
            End If
        End If
    Next

    rootPath = shell.ExpandEnvironmentStrings("%LocalAppData%") & "\Programs\Python"
    bestPath = ""
    bestVersion = -1
    Set re = New RegExp
    re.Pattern = "[^0-9]"
    re.Global = True
    If fso.FolderExists(rootPath) Then
        For Each folder In fso.GetFolder(rootPath).SubFolders
            If UCase(Left(folder.Name, 6)) = "PYTHON" Then
                candidate = fso.BuildPath(folder.Path, "python.exe")
                digits = re.Replace(folder.Name, "")
                If digits <> "" And Len(digits) < 9 And Acceptable(candidate) Then
                    If CDbl(digits) > bestVersion Then
                        candidate = ProbePython(Quote(candidate))
                        If Acceptable(candidate) Then
                            bestVersion = CDbl(digits)
                            bestPath = candidate
                        End If
                    End If
                End If
            End If
        Next
    End If
    ResolvePython = bestPath
End Function

Function ProbePython(commandText)
    Dim process, ticks, resultPath, resultFile, probe
    ProbePython = ""
    If probeResults.Exists(commandText) Then
        ProbePython = probeResults(commandText)
        Exit Function
    End If
    probeResults.Add commandText, ""
    resultPath = fso.BuildPath(shell.ExpandEnvironmentStrings("%TEMP%"), fso.GetTempName())
    probe = "import sys; from pathlib import Path; sys.exit(1) if sys.version_info < (3, 11) else None; Path(sys.argv[1]).write_text(sys.executable, encoding='utf-16')"
    On Error Resume Next
    Set process = shell.Exec(commandText & " -I -S -c " & Quote(probe) & " " & Quote(resultPath))
    If Err.Number <> 0 Then
        Err.Clear
        Exit Function
    End If
    On Error GoTo 0
    ticks = 0
    Do While process.Status = 0
        If ticks >= 200 Then
            StopProbe process
            Exit Do
        End If
        WScript.Sleep 50
        ticks = ticks + 1
    Loop
    ' Do not read inherited stdout pipes: a descendant can hold them open after
    ' the probe exits. A small Unicode result file also preserves non-ASCII paths.
    On Error Resume Next
    If process.Status <> 0 Then
        If process.ExitCode = 0 And fso.FileExists(resultPath) Then
            Set resultFile = fso.OpenTextFile(resultPath, 1, False, -1)
            ProbePython = Trim(resultFile.ReadAll)
            resultFile.Close
        End If
    End If
    If fso.FileExists(resultPath) Then fso.DeleteFile resultPath
    Err.Clear
    On Error GoTo 0
    probeResults(commandText) = ProbePython
End Function

Sub StopProbe(process)
    Dim killer, ticks
    On Error Resume Next
    Set killer = shell.Exec(Quote(shell.ExpandEnvironmentStrings("%SystemRoot%\System32\taskkill.exe")) & " /PID " & process.ProcessID & " /T /F")
    If Err.Number = 0 Then
        ticks = 0
        Do While killer.Status = 0 And ticks < 40
            WScript.Sleep 50
            ticks = ticks + 1
        Loop
        If killer.Status = 0 Then killer.Terminate
    End If
    Err.Clear
    If process.Status = 0 Then process.Terminate
    On Error GoTo 0
End Sub

Function Acceptable(pathText)
    Acceptable = False
    If pathText = "" Then Exit Function
    If InStr(LCase(pathText), "\microsoft\windowsapps\") > 0 Then Exit Function
    On Error Resume Next
    Acceptable = fso.FileExists(pathText)
    If Err.Number <> 0 Then
        Err.Clear
        Acceptable = False
    End If
    On Error GoTo 0
End Function

Function Quote(text)
    Quote = Chr(34) & text & Chr(34)
End Function
