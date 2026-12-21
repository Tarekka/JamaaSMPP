/************************************************************************
 * Copyright (C) 2007 Jamaa Technologies
 *
 * This file is part of Jamaa SMPP Library.
 *
 * Jamaa SMPP Library is free software. You can redistribute it and/or modify
 * it under the terms of the Microsoft Reciprocal License (Ms-RL)
 *
 * You should have received a copy of the Microsoft Reciprocal License
 * along with Jamaa SMPP Library; See License.txt for more details.
 *
 * Author: Benedict J. Tesha
 * benedict.tesha@jamaatech.com, www.jamaatech.com
 *
 ************************************************************************/

using System.Threading;

namespace JamaaTech.Smpp.Net.Lib.Util
{
    public abstract class RunningComponent
    {
        internal static readonly global::Common.Logging.ILog _Log = global::Common.Logging.LogManager.GetLogger(System.Reflection.MethodBase.GetCurrentMethod().DeclaringType);

        #region Variables
        protected bool vRunning;
        protected object vSyncRoot;
        protected Thread vRunningThread;
        private bool vStopOnNextCycle;
        #endregion

        #region Constructors
        public RunningComponent()
        {
            //Initit vSyncRoot
            vSyncRoot = new object();
            //vRunning = false; //false is the default boolean value anyway,  not need to set it
        }

        #endregion

        #region Properties
        public bool Running
        {
            get { lock (vSyncRoot) { return vRunning; } }
        }
        #endregion

        #region Methods
        #region Interface Methods
        public void Start()
        {
            lock (vSyncRoot)
            {
                if (vRunning) { return; }
                InitializeComponent();
                vStopOnNextCycle = false;
                vRunning = true;
                try
                {
                    RunThread();
                }
                catch
                {
                    vRunning = false;
                    vStopOnNextCycle = true;
                    vRunningThread = null;
                    throw;
                }
            }
        }

        public void Stop()
        {
            Stop(false);
        }

        public void Stop(bool allowCompleteCycle)
        {
            Thread threadToJoin = null;
            lock (vSyncRoot)
            {
                if (!vRunning) { return; }
                vStopOnNextCycle = true;
                if (!allowCompleteCycle) { threadToJoin = vRunningThread; }
            }

            if (threadToJoin == null || threadToJoin == Thread.CurrentThread) { return; }
            if (!threadToJoin.Join(5000))
            {
                // Keep ownership and Running truthful: a replacement may start only
                // after this worker has actually exited and cleared its own state.
                System.Diagnostics.Debug.WriteLine("RunningComponent did not stop within its join timeout");
            }
        }

        protected abstract void RunNow();

        protected virtual void ThreadCallback()
        {
            try
            {
                RunNow();
            }
            catch (System.Threading.ThreadAbortException)
            {
                // Ensure state is reset even if an abort was requested (legacy behavior)
                Thread.ResetAbort();
            }
            catch (System.Exception ex)
            {
                // Swallow to prevent crashing the process, but log for diagnostics
                System.Diagnostics.Debug.WriteLine($"RunningComponent terminated due to exception: {ex}");
                _Log.Error("RunningComponent terminated due to exception", ex);
            }
            finally
            {
                lock (vSyncRoot)
                {
                    if (vRunningThread == Thread.CurrentThread)
                    {
                        vRunning = false;
                        vRunningThread = null;
                        vStopOnNextCycle = true;
                    }
                }
            }
        }

        protected virtual void InitializeComponent() { }

        protected virtual bool CanContinue()
        {
            lock (vSyncRoot) { return !vStopOnNextCycle; }
        }

        protected virtual void StopOnNextCycle()
        {
            lock (vSyncRoot) { vStopOnNextCycle = true; }
        }
        #endregion

        #region Helper Methods
        private void RunThread()
        {
            vRunningThread = new Thread(new ThreadStart(ThreadCallback));
            //Make it a background thread so that it does not keep the
            //application running after the main threads exit
            vRunningThread.IsBackground = true;
            //Start the thread
            vRunningThread.Start();
        }
        #endregion
        #endregion
    }
}
